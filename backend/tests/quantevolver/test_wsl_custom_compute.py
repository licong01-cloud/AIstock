"""No node, database, catalog, model or factor execution in these tests."""
import asyncio
import hashlib
import io
import json
import os
import queue
import sys
from copy import deepcopy
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from backend.scripts import run_correlation_compute_wsl, run_official_evaluation_wsl, run_official_factor_full_compute_wsl
from backend.services.quantevolver import factor_zero_base as recovery
from backend.services.quantevolver import wsl_custom_compute as scope

G = scope.GIB


@pytest.fixture(autouse=True)
def isolated_pressure(monkeypatch):
    monkeypatch.setattr(scope, "_pressure", None)
    monkeypatch.setattr(scope.guard, "pressure_full", lambda path: 0.0)
    original = scope.pressure_sample

    def measured(job, parent, snapshot, limit):
        sample = dict(memory_full_avg10=0, io_full_avg10=0, swap_free=40 * G, disk_free_bytes=50 * G,
                      sample_time=1, swap_in_bytes=0, swap_out_bytes=0)
        sample.update(snapshot)
        return original(job, parent, sample, limit)

    monkeypatch.setattr(scope, "pressure_sample", measured)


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
        assert {"--user", "--scope", "--collect", "--slice=qe-training.slice", "--same-dir"} <= set(args)
        assert args[-3:] == [sys.executable, runner.__file__, str(payload)]
        official = runner is not run_correlation_compute_wsl
        assert f"--property=MemoryMax={(40 if official else 20) * G}" in args
        assert f"--property=MemorySwapMax={(24 if official else 16) * G}" in args
        assert reservation.call_args.args[-1] == (scope.guard.OFFICIAL if official else "cpu")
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
    (4, 0, 0, 57, 0), (12, 0, 0, 57, 1), (20, 5, 5, 57, 2),
    (20, 4, 48, 14, 0), (12, 4, 4, 57, 0),
    (20, 1, 49, 57, 0), (20, 0, 0, 14, 1), (20, 0, 0, 57, 3),
])
def test_budget(job_max, used, parent_used, available, expected):
    job = {"max": job_max * G, "current": used * G}
    parent = {"max": 56 * G, "current": parent_used * G}
    proof = scope.budget(job, parent, available * G, 8, 4 * G, 4 * G)
    assert proof["effective_max_workers"] == expected
    assert proof["effective_cgroup_limit_bytes"] == job_max * G
    assert proof["parent_slice_headroom_bytes"] == (56 - parent_used) * G
    if (job_max, used, parent_used, available) in {(20, 4, 48, 14), (12, 4, 4, 57)}:
        assert scope.budget(job, parent, available * G, 8, 0, 4 * G)["additional_workers"] == 1


@pytest.mark.parametrize("data", [b"", b"abc", b"\x00\xff" * 1048576 + b"tail"], ids=["empty", "abc", "multi"])
def test_value_checksum_streams_sha256_on_python310(tmp_path, data):
    from backend.services.quantevolver.factor_compute_preflight import value_checksum

    (tmp_path / "single").mkdir()
    (tmp_path / "single" / "A.parquet").write_bytes(data)
    expected = hashlib.sha256(data).hexdigest()
    assert value_checksum(tmp_path, "A") == expected
    with pytest.raises(FileNotFoundError):
        value_checksum(tmp_path, "missing")
    stream = io.BytesIO(data)
    stream.read = Mock(wraps=stream.read)
    root = MagicMock()
    (root / "single" / "A.parquet").open.return_value.__enter__.return_value = stream
    assert value_checksum(root, "A") == expected
    assert stream.read.call_count >= len(data) // (1024 * 1024) + 1
    assert all(0 < call.args[0] <= 1024 * 1024 for call in stream.read.call_args_list)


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


@pytest.mark.parametrize("kind", ["gpu", "cpu", "replay", "official_factor_full_compute"])
def test_official_lease_reservations_both_orders(kind):
    guard = scope.guard
    sample = dict(available=59_063_205_888, swap_free=36 * G, training_memory=243_040_256, training_swap=0,
                  memory_full_avg10=0, io_full_avg10=0)

    def policy(name):
        return dict(kind=name, peak_bytes=guard.PEAK_BYTES[name], schema=guard.SCHEMA,
                    resident_budget_bytes=56 * G, budget_bytes=88 * G, swap_bytes=32 * G,
                    job_swap_bytes=guard.job_swap_bytes(name))

    official = policy(guard.OFFICIAL)
    assert guard.CONTROL_PROFILE_GIB == (4, 4)
    assert (official["peak_bytes"], official["job_swap_bytes"]) == (40 * G, 24 * G)
    assert guard.admission_reason({}, official, sample) is None
    for existing, proposed in ((kind, guard.OFFICIAL), (guard.OFFICIAL, kind)):
        assert guard.admission_reason({"live": policy(existing)}, policy(proposed), sample) == "official_slice_reservations"
    for field, value in (("available", 44 * G - 1), ("training_memory", 16 * G + 1),
                         ("swap_free", 28 * G - 1), ("training_swap", 8 * G + 1)):
        assert guard.admission_reason({}, official, {**sample, field: value}) == "official_slice_headroom"


@pytest.mark.parametrize("pressure", ["none", "job", "parent", "host", "swap", "pending"])
def test_287_after_shared_context(headroom, monkeypatch, pressure):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    job, host = headroom
    host.return_value = {"available": 41_065_058_304}
    for path, current in ((job, 19_431_854_080), (job.parent, 19_539_365_888)):
        (path / "memory.current").write_text(str(current))
        (path / "memory.swap.current").write_text("4681064448")
        # Synthetic breakdown only. Even the clean candidate must not finance a launch.
        (path / "memory.stat").write_text("\n".join(f"{k} {v * G}" for k, v in dict(
            anon=6, file=12, inactive_file=10, active_file=2, file_dirty=1, file_writeback=1,
            file_mapped=1, shmem=1).items()))
    with pytest.raises(scope.InsufficientHeadroom):
        scope.capacity(1, peak=8 * G, running_peak=12 * G)
    assert scope.last_proof["net_headroom_bytes"] == 969_240_576
    assert scope.last_proof["parent_slice_headroom_bytes"] == 40_590_176_256
    assert scope.last_proof["job"]["stat"]["anon"] == 6 * G
    assert scope.last_proof["job"]["clean_inactive_file_estimate_bytes"] == 6 * G
    monkeypatch.setattr(scope, "_peak", 40 * G)
    (job / "memory.max").write_text(str(40 * G))
    (job / "memory.swap.max").write_text(str(24 * G))
    worker = batch.OfficialFactorBatchComputeService()
    snap = batch.ResourceSnapshot(100, 80, 0, 39000, 90)
    assert scope.load_estimates() == dict(base=scope.CONTEXT_RESERVE, peak=12 * G)
    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_ESTIMATED_WORKER_MB", "1")
    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_METRIC_ESTIMATED_WORKER_MB", "1")
    assert worker._select_metric_workers(2, snap) == 1
    assert scope.last_proof["estimated_worker_peak_bytes"] == 8 * G
    assert worker._select_batch_workers(2, snap) == 1
    assert scope.last_proof["estimated_worker_peak_bytes"] == 12 * G
    assert scope.last_proof["net_headroom_bytes"] == 39 * G - 19_431_854_080 - 4_681_064_448
    if pressure == "none":
        (job / "memory.stat").write_text("file invalid")
        assert worker._select_batch_workers(2, snap) == 1
        assert scope.last_proof["job"]["stat"] is None
        (job / "memory.swap.max").write_text(str(25 * G))
        with pytest.raises(RuntimeError, match="limits_mismatch"):
            worker._select_batch_workers(2, snap)
        return
    if pressure == "job":
        (job / "memory.current").write_text(str(28 * G))
    elif pressure == "parent":
        (job.parent / "memory.current").write_text(str(44 * G))
    elif pressure == "host":
        host.return_value = {"available": 16 * G}
    elif pressure == "swap":
        (job.parent / "memory.swap.current").write_text(str(32 * G))
    elif pressure == "pending":
        worker._running_factors = {"still-running": {}}
    with pytest.raises(scope.InsufficientHeadroom):
        worker._select_metric_workers(2, snap)
    assert scope.last_proof["additional_workers"] == 0
    with pytest.raises(scope.InsufficientHeadroom):
        worker._worker_limit(2, snap, running=int(pressure == "pending"), resident_bytes=4 * G)
    assert scope.last_proof["pending_running_bytes"] == (12 * G if pressure == "pending" else 0)


def test_one_shot_close_panel_exact_pit_and_forward_returns(tmp_path):
    import numpy as np
    import pandas as pd
    from backend.services.quantevolver import qe_eval_v2_metric_engine as engine
    from backend.services.quantevolver import qe_eval_v2_qlib_reader as reader

    for directory in ("calendars", "instruments", "features/sh600000"):
        (tmp_path / directory).mkdir(parents=True)
    dates = pd.date_range("2026-01-01", periods=36)
    (tmp_path / "calendars/day.txt").write_text("\n".join(dates.strftime("%Y-%m-%d")))
    (tmp_path / "instruments/all.txt").write_text(
        "SH600000\t2026-01-01\t2026-01-08\nSH600000\t2026-01-10\t2026-02-05\n")
    values = np.arange(37, dtype="<f")
    values[5] = 0
    values.tofile(tmp_path / "features/sh600000/close.day.bin")
    context = engine.prepare_shared_context(tmp_path, "2026-01-02", "2026-02-04", load_suspend_d=False,
                                            load_st_pit_mask=False, cache_close_prices=False)
    assert str(tmp_path) not in reader._close_cache
    prices = reader.read_close_prices(tmp_path, "2026-01-02", "2026-02-04")["close"].unstack("instrument")
    assert str(tmp_path) in reader._close_cache and dates[8] not in prices.index and pd.isna(prices.iloc[3, 0])
    pd.testing.assert_frame_equal(context["close_unstacked"], prices, check_exact=True)
    for name, shift in engine.HOLDING_PERIODS.items():
        pd.testing.assert_frame_equal(context["fwd_ret_mats"][name], prices.shift(-shift) / prices.shift(-1) - 1,
                                      check_exact=True)


@pytest.fixture
def empty(tmp_path, monkeypatch):
    from backend.services.quantevolver import official_factor_batch_compute_service as service

    monkeypatch.setattr(service, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    plan = dict(binding_digest="a" * 64, release_id="release", manifest_sha256="b" * 64,
                pit_version="pit", universe_key="formal", factor_data_dir="/f", qlib_bin_path="/q",
                start_date="2026-01-01", backtest_end="2026-01-02")
    plan["dataset_binding"] = {"node_id": "node", "binding_sha256": "a" * 64}
    names = [f"f{i}" for i in range(606)]
    payload = dict(**plan, monthly_binding=plan, factor_names=names, task_id="worker",
                   definitions={str(i): {"digest": str(i), "state": "enabled"} for i in range(606)},
                   compute_isolation=scope.CONTRACT)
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


@pytest.fixture
def incident(empty, monkeypatch, tmp_path):
    root, payload = empty
    state = tmp_path / "state"
    (state / "logs/_pids").mkdir(parents=True)
    (state / "data").mkdir()
    task = dict(id=286, status="running", name="pinned", payload=payload, task_type="official_evaluation",
                updated_at="2026-12-28T14:36:31.027526+08:00")
    raw = json.dumps(task).encode()
    (state / "data/tasks.jsonl").write_bytes(raw)
    (state / "data/results.jsonl").touch()
    (state / "logs/286.log").write_bytes(b"started")
    monkeypatch.setattr(recovery, "INCIDENT", dict(dispatch="dispatch", worker="worker", remote="286",
                        binding=payload["binding_digest"], native=recovery.sha(raw), log=recovery.sha(b"started"),
                        updated_at=task["updated_at"]))
    from backend.services.quantevolver.monthly_factor_plan import digest

    recovery.INCIDENT["batch"] = recovery.frozen(payload)
    recovery.INCIDENT["roster"] = digest(sorted(payload["factor_names"]))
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

    monkeypatch.setattr(probe, "restored_and_idle", Mock(return_value=456))
    # Exercise the actual worker probe on a private fixture on both platforms.
    monkeypatch.setattr(probe, "os", Mock(name="posix"))
    probe.os.name = "posix"

    monkeypatch.setattr(probe, "subprocess", Mock())
    probe.subprocess.check_output.return_value = str(state)

    def evidence(path, status):
        return probe.inspect(path, recovery.INCIDENT, status)

    def write_fail(*args, **kwargs):
        assert kwargs["json_body"] == {"status": "fail"}
        task.update(status="fail", updated_at="2026-12-28T15:00:00+08:00")
        (state / "data/tasks.jsonl").write_text(json.dumps(task) + "\n")
        return Mock()

    client.proxy_request.side_effect = write_fail
    monkeypatch.setattr(recovery, "runtime_manifest", evidence)
    return root, state, original, task, client


def test_orphan_requires_native_and_runtime_evidence(incident):
    root, state, original, task, client = incident
    pid = state / "logs/_pids/286.pid.json"
    pid.touch()
    with pytest.raises(ValueError):
        asyncio.run(recovery.reconcile_orphan(client, original, state, recovery.runtime_manifest))
    pid.unlink()
    with pytest.raises(ValueError):
        asyncio.run(recovery.reconcile_orphan(client, original, state, lambda *_: False))
    client.proxy_request.assert_not_called()
    for expected in ("reconciled_failed", "already_failed"):
        assert asyncio.run(recovery.reconcile_orphan(client, original, state, recovery.runtime_manifest)) == expected
    client.proxy_request.assert_awaited_once()
    original["status"] = "failed"
    prior = task["payload"]
    retry = dict(prior, resumed_from_task_id="dispatch", resume_attempt_id="worker", task_id="second")
    asyncio.run(recovery.verify_retry(client, original, prior, retry))
    assert recovery.claim(retry) == (root, None)
    with pytest.raises(ValueError):
        recovery.claim(retry)
    assert list(root.parent.parent.iterdir()) == [root.parent]


@pytest.mark.parametrize("change", ["missing", "null", "object", "results", "pid", "log", "worker", "name",
                                    "ledger", "timestamp", "deleted", "process", "outputs", "disk_result", "legacy"])
def test_fail_rechecks_all_evidence(incident, change, monkeypatch):
    from backend.scripts import inspect_custom_compute_orphan_wsl as probe

    root, state, original, task, client = incident
    asyncio.run(recovery.reconcile_orphan(client, original, state, recovery.runtime_manifest))
    original["status"] = "failed"
    prior = task["payload"]
    retry = dict(prior, resumed_from_task_id="dispatch", resume_attempt_id="worker", task_id="second")
    invalid = {"missing": {}, "null": {"items": None}, "object": {"items": {}}, "results": {"items": [{}]}}
    ledger = state / "data/tasks.jsonl"
    if change in invalid:
        client.get_scheduler_results.return_value = invalid[change]
    elif change == "pid":
        (state / "logs/_pids/286.pid.json").touch()
    elif change == "log":
        (state / "logs/286.log").write_text("changed")
    elif change == "worker":
        client.get_scheduler_task.return_value = {"task": dict(task, payload=dict(prior, task_id="changed"))}
    elif change == "name":
        client.get_scheduler_task.return_value = {"task": dict(task, name="other")}
    elif change == "ledger":
        ledger.write_text(json.dumps(dict(task, arbitrary=True)))
    elif change == "timestamp":
        ledger.write_text(json.dumps(dict(task, updated_at=recovery.INCIDENT["updated_at"])))
    elif change == "deleted":
        ledger.unlink()
    elif change == "process":
        monkeypatch.setattr(probe, "restored_and_idle", Mock(side_effect=RuntimeError("live")))
    elif change == "outputs":
        (root / "single/factor").touch()
    else:
        key = "worker" if change == "legacy" else 286
        (state / "data/results.jsonl").write_text(json.dumps({"task_id": key}))
    with pytest.raises((ValueError, RuntimeError, OSError)):
        asyncio.run(recovery.verify_retry(client, original, prior, retry))
    assert "zero_base" not in retry
    with pytest.raises((ValueError, RuntimeError, OSError)):
        asyncio.run(recovery.reconcile_orphan(client, original, state, recovery.runtime_manifest))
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
    cursor.fetchone.return_value = {"task_id": "sibling", "status": "pending", "remote_task_id": None}
    with pytest.raises(ValueError, match="active"):
        lock_compute_submission(cursor, "node", {"resumed_from_task_id": "old"})
    assert "pg_advisory_xact_lock" in cursor.execute.call_args_list[0].args[0]
    assert cursor.execute.call_args_list[1].args[1][:2] == ("node", "old")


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


@pytest.mark.parametrize("official", [False, True])
def test_manager_identity_and_session_survive_reexec(monkeypatch, tmp_path, capsys, official):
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
    monkeypatch.setattr(scope, "_peak", scope.PEAK)
    if official:
        monkeypatch.setattr(sys, "argv", [run_official_evaluation_wsl.__file__])
        monkeypatch.setattr(scope, "windows_available", lambda: 42 * G)
    ram_limit, swap_limit, kind = (40, 24, scope.guard.OFFICIAL) if official else (20, 16, "cpu")
    record = dict(unit=unit, pid=os.getpid(), start="42", peak_bytes=ram_limit * G, kind=kind)
    leases.write_text(json.dumps({identity: record}))
    monkeypatch.setenv("AISTOCK_CUSTOM_SCOPE", identity)
    monkeypatch.setattr(scope, "Path", lambda _: runtime)
    monkeypatch.setattr(scope, "current_group", lambda: group)
    for path, ram, swap in [(target, ram_limit, swap_limit), (target.parent, 56, 32)]:
        for field, amount in {"max": ram, "current": 0, "swap.max": swap, "swap.current": 0}.items():
            (path / ("memory." + field)).write_text(str(amount * G))
        (path / "memory.high").write_text("max")
    payload = {"workers": 8, "max_workers": 1}
    scope.enter(payload)
    assert json.loads(capsys.readouterr().out)["cgroup"] == group
    assert payload == {"workers": 1 if official else 3, "max_workers": 1}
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


@pytest.mark.parametrize("options", [
    {"compute_device": "gpu"}, {"resources": {"compute_device": "cuda", "GPU": 1}},
    {"compute_device": "cuda", "limits": [{"gpu": 0}]}, {"compute_device": "cuda", "gpu": 2},
])
def test_direct_device_policy_before_lease(options, monkeypatch, tmp_path, capsys):
    runner = run_correlation_compute_wsl
    path = tmp_path / "payload.json"
    path.write_text(json.dumps(options))
    monkeypatch.setattr(sys, "argv", [runner.__file__, str(path)])
    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda _: None)
    monkeypatch.setattr(scope, "_scope", None)
    monkeypatch.setattr(scope, "_peak", scope.PEAK)
    monkeypatch.setattr(scope, "current_group", lambda: "/init.scope")
    monkeypatch.setattr(scope.guard, "process_start", lambda pid: "42")
    monkeypatch.setattr(os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(os, "getpgrp", os.getpid, raising=False)
    monkeypatch.setattr(os, "getsid", lambda _: os.getpid(), raising=False)
    monkeypatch.delenv("AISTOCK_CUSTOM_SCOPE", raising=False)
    lease = Mock(side_effect=RuntimeError("lease boundary"))
    monkeypatch.setattr(scope, "reserve", lease)
    assert runner.main() == 1
    error = json.loads(capsys.readouterr().out.splitlines()[-1])["data"]["error"]
    if "limits" in options or options.get("gpu") == 2:
        assert "GPU" in error
        with pytest.raises(ValueError, match="GPU"):
            scope.enter(options)
        lease.assert_not_called()
    else:
        assert error == "lease boundary"
        with pytest.raises(RuntimeError, match="lease boundary"):
            scope.enter(options)
        assert [call.args[-1] for call in lease.call_args_list] == ["gpu", "gpu"]
        assert scope._peak == 32 * G


@pytest.fixture
def headroom(tmp_path, monkeypatch):
    job = tmp_path / "qe-training.slice" / "qe-job-fixture.scope"
    job.mkdir(parents=True)
    monkeypatch.setattr(scope, "ROOT", tmp_path)
    monkeypatch.setattr(scope, "_scope", job)
    monkeypatch.setattr(scope, "_peak", scope.PEAK)
    monkeypatch.setattr(scope, "last_proof", None)
    monkeypatch.setattr(scope, "current_group", lambda: "/qe-training.slice/qe-job-fixture.scope")
    host = Mock(return_value={"available": 57 * G})
    monkeypatch.setattr(scope.guard, "memory_snapshot", host)
    for path, ram, swap in [(job, 20, 16), (job.parent, 56, 32)]:
        for field, amount in {"max": ram, "current": 4, "swap.max": swap, "swap.current": 0}.items():
            (path / ("memory." + field)).write_text(str(amount * G))
    return job, host


@pytest.mark.parametrize("pressure", ["job", "parent", "host"])
def test_pit_shrinks_headroom_before_load_once(headroom, tmp_path, monkeypatch, pressure):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    job, host = headroom
    worker = batch.OfficialFactorBatchComputeService()
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR", tmp_path)
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda _: None)
    monkeypatch.setattr(worker, "_assert_official_cache_root", Mock())
    worker._eligibility_service = Mock()
    worker._eligibility_service.list_eligible_factors.return_value = [{"factor_name": "one"}]
    worker._universe_service = Mock()
    worker._universe_service.metadata.return_value = {}

    def pit(**kwargs):
        assert host.call_count == 1
        if pressure == "parent":
            (job.parent / "memory.current").write_text(str(48 * G))
        elif pressure == "job":
            (job / "memory.current").write_text(str(12 * G))
        else:
            host.return_value = {"available": 12 * G}

    worker._universe_service.build_eligible_index.side_effect = pit
    loader = Mock(side_effect=AssertionError("load after denial"))
    monkeypatch.setattr(batch.BacktestBaseDataMemoryCache, "load_once", loader)
    with pytest.raises(RuntimeError, match="insufficient_headroom"):
        worker.compute(dict(task_id="pit", factor_names=["one"], factor_data_dir="/fixture",
                            start_date="2026-01-01", end_date="2026-01-02", workers=4))
    loader.assert_not_called()
    assert host.call_count == 2
    assert scope.last_proof["effective_max_workers"] == 0
    assert scope.last_proof["net_headroom_bytes"] == 3 * G
    receipt = json.loads(worker._progress_receipt._path.read_bytes())
    assert receipt["scope"] == scope.last_proof
    assert receipt["last_event"] == "factor_plan_ready" and receipt["active_factor_names"] == []
    # load_once already returned in the resident case, so no second base charge.
    assert scope.capacity(2, base=0, peak=4 * G) == 1


def test_shrinking_parent_stops_next_fork_and_preserves_admission_proof(headroom, monkeypatch, tmp_path):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    job, host = headroom
    events = []
    worker = batch.OfficialFactorBatchComputeService(event_emitter=events.append)
    worker._progress_receipt = batch.OfficialFactorComputeProgressReceipt("test")
    worker._progress_receipt._path = tmp_path / "proof.json"
    worker._create_worker_frame_dir = lambda **kwargs: None
    worker._terminate_running_factors = Mock()
    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_ESTIMATED_WORKER_MB", "4096")
    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_MAX_EFFECTIVE_WORKERS", "2")
    snap = batch.ResourceSnapshot(100, 80, 0, 70000, 90)
    monkeypatch.setattr(batch, "_resource_snapshot", lambda **kw: snap)
    assert worker._select_batch_workers(8, snap) == 2
    ctx = Mock()
    ctx.Process.return_value.pid = 100
    ctx.Process.return_value.start.side_effect = lambda: (job.parent / "memory.current").write_text(str(52 * G))
    monkeypatch.setattr(batch.multiprocessing, "get_context", lambda method: ctx)
    with pytest.raises(RuntimeError, match="insufficient_headroom"):
        worker._compute_batch_frames_with_process_timeouts(
            Mock(), [dict(factor_name=n, code_text="fixture") for n in ("a", "b")], max_workers=2,
            timeout_sec=60, task_id="test", batch_id="batch", swap_baseline_mb=0)
    ctx.Process.return_value.start.assert_called_once()
    receipt = json.loads((tmp_path / "proof.json").read_bytes())
    assert events[0]["effective_workers"] == 2
    assert receipt["scope"] == scope.last_proof
    assert receipt["last_event"] == "worker_admission_denied"
    assert receipt["scope"]["effective_max_workers"] == receipt["scope"]["running_workers"] == 1
    assert events[0]["running_workers"] == len(receipt["active_factor_names"]) == 1
    assert scope.last_proof["additional_workers"] == 0 and host.call_count == 3


def test_live_peak_reservation_exact_boundary_and_unattributed_pages():
    job = {"max": 20 * G, "current": 4 * G + G // 8}
    parent = {"max": 56 * G, "current": 43 * G + G // 8}
    proof = scope.budget(job, parent, 20 * G, 2, 0, 4 * G, running=2, resident_bytes=4 * G)
    assert proof["pending_running_bytes"] == 8 * G - G // 8
    assert (proof["additional_workers"], proof["effective_max_workers"]) == (1, 3)
    parent["current"] += 1
    assert scope.budget(job, parent, 20 * G, 2, 0, 4 * G, running=2, resident_bytes=4 * G)["additional_workers"] == 0
    parent["current"] -= 1
    # After a sibling exits, its retained pages cannot be attributed to live workers.
    assert scope.budget(job, parent, 20 * G, 2, 0, 4 * G, running=2)["additional_workers"] == 0


def test_metric_wave_reserves_live_factor_peak(headroom, monkeypatch, tmp_path):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    job, _ = headroom
    (job.parent / "memory.current").write_text(str(45 * G))
    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_ESTIMATED_WORKER_MB", "4096")
    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_METRIC_ESTIMATED_WORKER_MB", "8192")
    worker = batch.OfficialFactorBatchComputeService()
    worker._progress_receipt = batch.OfficialFactorComputeProgressReceipt("metrics")
    worker._progress_receipt._path = tmp_path / "metrics.json"
    worker._running_factors = {"A": {}}
    snap = batch.ResourceSnapshot(100, 80, 0, 70000, 90)
    with pytest.raises(RuntimeError, match="insufficient_headroom"):
        worker._select_metric_workers(1, snap)
    receipt = json.loads(worker._progress_receipt._path.read_bytes())
    assert receipt["active_factor_names"] == ["A"]
    assert receipt["scope"] == scope.last_proof
    assert scope.last_proof["pending_running_bytes"] == 4 * G
    worker._running_factors.clear()
    assert worker._select_metric_workers(1, snap) == 1


@pytest.mark.parametrize("job_max,parent_used,available,peak,tight_parent,tight_host", [
    (20, 46, 18, 4, 50, 14), (32, 30, 34, 12, 40, 24),
])
@pytest.mark.parametrize("mode", ["denied", "concurrent", "released", "recovered", "still_exiting"])
def test_live_peak_reservation_before_next_fork(headroom, monkeypatch, tmp_path, mode,
                                               job_max, parent_used, available, peak, tight_parent, tight_host):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    job, host = headroom
    monkeypatch.setattr(scope, "_peak", job_max * G)
    (job / "memory.max").write_text(str(job_max * G))
    (job.parent / "memory.current").write_text(str(parent_used * G))
    host.return_value = {"available": available * G}
    if peak == 4:
        monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_ESTIMATED_WORKER_MB", "4096")
    else:
        monkeypatch.delenv("AISTOCK_OFFICIAL_FACTOR_ESTIMATED_WORKER_MB", raising=False)
    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_MAX_EFFECTIVE_WORKERS", "2")
    snap = batch.ResourceSnapshot(100, 80, 0, 70000, 90)
    monkeypatch.setattr(batch, "_resource_snapshot", lambda **kw: snap)
    path = tmp_path / "live.json"
    observations = []

    def capture(event):
        receipt = json.loads(path.read_bytes())
        assert receipt["scope"] == scope.last_proof
        assert receipt["scope"]["running_workers"] == len(receipt["active_factor_names"]) == event["running_workers"]
        observations.append(receipt)

    worker = batch.OfficialFactorBatchComputeService(event_emitter=capture)
    worker._progress_receipt = batch.OfficialFactorComputeProgressReceipt("test")
    worker._progress_receipt._path = path
    worker._create_worker_frame_dir = lambda **kwargs: None
    worker._terminate_running_factors = Mock()
    worker._check_resource_gate = Mock(return_value=batch.ResourceGateDecision(True, None, {}))
    assert worker._select_batch_workers(2, snap) == 2
    ctx = Mock()
    processes = {name: Mock(pid=pid) for pid, name in enumerate(("A", "B"), 100)}
    processes["A"].is_alive.return_value = mode != "released"
    ctx.Process.side_effect = lambda **kw: processes[kw["args"][2]]
    monkeypatch.setattr(batch.multiprocessing, "get_context", lambda method: ctx)
    monkeypatch.setattr(batch.time, "sleep", lambda _: None)

    def start_a():
        (job / "memory.current").write_text(str(4 * G + G // 8))
        if mode != "concurrent":
            (job.parent / "memory.current").write_text(str(tight_parent * G))
            host.return_value = {"available": tight_host * G}

    processes["A"].start.side_effect = start_a

    class StopAtDrain(Exception):
        pass

    def drain():
        if mode == "denied" or processes["B"].start.called or len(observations) > 2:
            raise StopAtDrain
        assert len(observations) == 2 and observations[-1]["last_event"] == "worker_admission_denied"
        if mode in ("released", "still_exiting") and not processes["A"].join.called:
            if mode == "released":
                (job / "memory.current").write_text(str(4 * G))
            return "A", batch.FactorExecutionResult(factor_name="A", success=True)
        if mode == "recovered":
            (job.parent / "memory.current").write_text(str(parent_used * G))
            host.return_value = {"available": available * G}
        raise queue.Empty

    ctx.Queue.return_value.get_nowait.side_effect = drain
    with pytest.raises(StopAtDrain):
        worker._compute_batch_frames_with_process_timeouts(
            Mock(), [dict(factor_name=n, code_text="fixture") for n in ("A", "B")], max_workers=2,
            timeout_sec=60, task_id="test", batch_id="batch", swap_baseline_mb=0)
    processes["A"].start.assert_called_once()
    first = observations[0]["scope"]
    assert observations[0]["active_factor_names"] == ["A"]
    assert (first["sampled_running_workers"], first["sampled_additional_workers"]) == (0, 2)
    assert (first["running_workers"], first["additional_workers"], first["effective_max_workers"]) == (1, 1, 2)
    assert first["sampled_pending_running_bytes"] == 0 and first["pending_running_bytes"] == peak * G
    if mode != "concurrent":
        denied = observations[1]["scope"]
        assert denied["net_headroom_bytes"] == (5 if peak == 4 else 15) * G
        assert denied["pending_running_bytes"] == peak * G - G // 8
        assert (denied["running_workers"], denied["additional_workers"], denied["effective_max_workers"]) == (1, 0, 1)
    if mode == "still_exiting":
        processes["B"].start.assert_not_called()
        assert host.call_count == 4
        assert observations[-1]["scope"] == scope.last_proof
        assert scope.last_proof["pending_running_bytes"] == peak * G
    elif mode == "denied":
        processes["B"].start.assert_not_called()
        assert scope.last_proof == denied == json.loads(path.read_bytes())["scope"]
        assert host.call_count == 3
    else:
        processes["B"].start.assert_called_once()
        names = ["B"] if mode == "released" else ["A", "B"]
        if mode == "released":
            assert observations[2]["last_event"] == "factor_workers_released"
            assert observations[2]["scope"]["running_workers"] == 0
            assert observations[2]["active_factor_names"] == []
        assert observations[-1]["active_factor_names"] == names
        last = observations[-1]["scope"]
        assert (last["sampled_running_workers"], last["sampled_additional_workers"]) == (len(names) - 1, 1)
        assert (last["running_workers"], last["additional_workers"], last["effective_max_workers"]) == (
            len(names), 0, len(names))
        assert last["pending_running_bytes"] == (peak * G if mode == "released" else 2 * peak * G - G // 8)
        assert host.call_count == (3 if mode == "concurrent" else 4)


def _scheduler_rows(stdout, returncode, remote):
    """4008ba77 worker_stub and task_service result contract, using in-memory JSONL."""
    def custom_task_result(line):
        if not line.lstrip().startswith("{"):
            return None
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            return None
        if not isinstance(parsed, dict):
            return None
        if parsed.get("type") == "result" and isinstance(parsed.get("data"), dict):
            return dict(parsed["data"])
        return parsed if "success" in parsed else None

    data = next((row for line in reversed(stdout.splitlines()) if (row := custom_task_result(line)) is not None), {})
    success = returncode == 0 and data.get("success") is True
    result = dict(data, success=success, task_type="official_evaluation", returncode=returncode)
    rows = [dict(task_id=288, success=False, returncode=-9), {"task_id": remote, **result}]
    return [row for row in rows if str(row.get("task_id")) == str(remote)]


@pytest.mark.parametrize("runner", [run_official_evaluation_wsl, run_official_factor_full_compute_wsl])
@pytest.mark.parametrize("case", ["structured_failure", "killed", "success", "interrupted"])
def test_deployed_result_order_and_observer(runner, case, tmp_path, monkeypatch, capsys):
    from backend.services import dispatch_service as dispatch
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    path = tmp_path / "input.json"
    path.write_text(json.dumps(dict(task_id="business", handler_task_type="official_factor_full_compute")))
    monkeypatch.setattr(sys, "argv", [runner.__file__, str(path)])
    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda _: None)
    monkeypatch.setattr(scope, "enter", lambda _: None)
    result = dict(task_id="business", success=case == "success", runtime_validation={"gate_status": "fixture"})
    monkeypatch.setattr(batch.OfficialFactorBatchComputeService, "compute", lambda self, payload: result)
    rc = -9 if case == "killed" else runner.main()
    stdout = capsys.readouterr().out
    assert rc == (-9 if case == "killed" else 0 if case == "success" else 1)
    rows = _scheduler_rows(stdout, rc, "287")
    assert len(rows) == 1 and str(rows[0]["task_id"]) == "287"
    if case != "killed":
        assert rows[0]["worker_task_id"] == "business"
        assert "task_id" not in json.loads(stdout.splitlines()[-1])["data"]
        assert not scope.failed_exit({"items": rows}, "287", "another-worker")
    assert scope.failed_exit({"items": rows}, "287", "business") == (case != "success")
    assert not scope.failed_exit({"items": rows}, "288")
    service = dispatch.DispatchService()
    task = dict(task_id="dispatch", remote_task_id="287", node_id="node", status="running",
                task_type="official_factor_full_compute")
    snapshot = dict(tasks=[task], nodes=[dict(node_id="node", api_base_url="isolated")])
    client = Mock()
    status = "fail" if case == "structured_failure" else "running"
    client.get_task_progress = AsyncMock(return_value={"status": status})
    client.get_scheduler_results = AsyncMock(return_value={"items": rows})
    monkeypatch.setattr(dispatch, "ComputeNodeClient", lambda url: client)
    monkeypatch.setattr(dispatch, "get_conn", Mock(return_value=MagicMock()))
    update = Mock(return_value=task)
    monkeypatch.setattr(service, "_update_observed_task_fields", update)
    monkeypatch.setattr(service, "_add_event", Mock())
    asyncio.run(service.sync_running_tasks(snapshot=snapshot))
    if case == "success":
        update.assert_not_called()
    else:
        assert update.call_args.kwargs["status"] == "failed" and update.call_args.kwargs["finished_at"]
    if case == "interrupted":
        assert update.call_args.args[0]["_exit_worker_task_id"] == "business"
        client.get_scheduler_task = AsyncMock(return_value={"task": dict(id=287, status="running")})
        prior = {"monthly_binding": {"dataset_binding": {"node_id": "node"}}}
        with pytest.raises(ValueError, match="native failure"):
            asyncio.run(recovery.verify_retry(client, task, prior, {}))



class AdmissionStore:
    """Two independent checkout sessions using pg_pool's real commit and rollback contexts."""

    def __init__(self, monkeypatch, source):
        import threading
        from backend.db import pg_pool
        from backend.services import dispatch_service as dispatch

        self.lock = threading.Lock()
        self.barrier = None
        self.fail_first = False
        self.source = source
        self.ancestors = {}
        self.before_lock = None
        self.inserts = []
        self.pending = []
        self.jobs = []
        self.transactions = []
        self.rechecks = []
        self.remote = []
        self.rollbacks = 0
        self.original_job = True
        self.get_conn = pg_pool.get_conn
        monkeypatch.setattr(pg_pool, "_DB_POOL", None)
        monkeypatch.setattr(pg_pool, "_db_cfg", lambda: {})
        monkeypatch.setattr(pg_pool.psycopg2, "connect", lambda: AdmissionConnection(self))
        monkeypatch.setattr(pg_pool, "_reset_checkout_session", lambda conn: None)
        monkeypatch.setattr(pg_pool, "_apply_statement_timeout", lambda conn: None)
        monkeypatch.setattr(dispatch, "get_conn", self.checkout)
        monkeypatch.setattr(pg_pool, "get_conn", self.checkout)

    def checkout(self, **kwargs):
        if kwargs:
            assert kwargs == {"autocommit": False, "manage_transaction": True}
            self.transactions.append(kwargs)
        return self.get_conn(**kwargs)


class AdmissionConnection:
    def __init__(self, store):
        self.store = store
        self.held = self.closed = False
        self.dispatch = self.job = None

    def get_transaction_status(self):
        return 0

    def cursor(self, **kwargs):
        from contextlib import nullcontext

        return nullcontext(self)

    def close(self):
        assert not self.held
        self.closed = True

    def commit(self):
        assert self.held and not self.autocommit and not self.closed
        if self.store.fail_first:
            self.store.fail_first = False
            raise RuntimeError("commit interrupted")
        assert self.dispatch
        self.store.pending.append(self.dispatch)
        if self.job:
            self.store.jobs.append(self.job)
        self.held = False
        self.store.lock.release()

    def rollback(self):
        self.store.rollbacks += 1
        self.dispatch = self.job = None
        if self.held:
            self.held = False
            self.store.lock.release()

    def fetchone(self):
        return self.row

    def execute(self, sql, args):
        assert not self.closed
        db = self.store
        source = db.source
        self.row = None
        if "pg_advisory_xact_lock" in sql and args[0].startswith("factor-batch:"):
            assert not self.autocommit and not self.held and len(args[0]) == len("factor-batch:") + 64
            self.logical_key = args[0]
        elif "factor_names}') ?|" in sql:
            assert self.autocommit or self.logical_key.startswith("factor-batch:")
            assert "node_id <>" in sql and "logical_binding_digest" in sql
            if db.pending:
                self.row = dict(db.pending[0], node_id="node")
        elif "SELECT job_id FROM market.ingestion_jobs" in sql and "continuation_grant" in sql:
            assert "resumed_from_task_id" in sql and args[0] == args[1]
            for job in db.jobs:
                if json.loads(job[-1]).get("resumed_from_task_id") == args[0]:
                    self.row = {"job_id": job[0]}
                    break
        elif "pg_advisory_xact_lock" in sql:
            assert not self.autocommit and args == ("official-compute:node",)
            if db.barrier:
                db.barrier.wait(timeout=5)
            assert db.lock.acquire(timeout=5)
            self.held = True
            if db.before_lock:
                db.before_lock()
        elif "ORDER BY created_at" in sql:
            assert self.autocommit or self.held
            assert "status = 'failed'" in sql and "monthly_binding,binding_digest" in sql
            assert "IS NOT DISTINCT FROM" in sql and "@>" in sql and "<@" in sql
            node, retry, excluded, ancestors, binding, version, names, same = args
            assert "task_id::text <> ALL" in sql
            assert names == same and retry == excluded
            if db.pending:
                self.row = db.pending[0]
                return
            for row in (source, *db.ancestors.values()):
                if not row:
                    continue
                prior = row["config"]["payload"]
                if (row["node_id"] == node and row["task_id"] != excluded and row["task_id"] not in ancestors
                        and prior["monthly_binding"]["binding_digest"] == binding
                        and prior.get("cache_generation") == version
                        and set(prior["factor_names"]) == set(json.loads(names))):
                    self.row = row
                    return
        elif "FOR UPDATE" in sql:
            assert self.held and not self.autocommit
            if "ingestion_jobs" in sql:
                assert args == ("worker", "dispatch", "a" * 64)
                db.rechecks.append("job")
                if db.original_job:
                    self.row = {"job_id": "worker"}
            elif "SELECT remote_task_id, config" in sql:
                assert "status = 'failed'" in sql and "remote_task_id IS NOT NULL" in sql
                db.rechecks.append("ancestor")
                row = db.ancestors.get(args[0])
                if row and row["status"] == "failed" and args == (row["task_id"], row["node_id"]):
                    self.row = dict(config=row["config"], remote_task_id=row["remote_task_id"])
            else:
                db.rechecks.append("source")
                assert "status = 'failed'" in sql and "config =" in sql
                if (source["status"] == "failed" and args[:3] == (source["task_id"], "node", source["remote_task_id"])
                        and json.loads(args[3]) == source["config"]):
                    self.row = source
        elif "INSERT INTO market.ingestion_jobs" in sql:
            assert self.held and not self.autocommit
            db.inserts.append("job")
            self.job = args
        elif "INSERT INTO infra.dispatch_tasks" in sql:
            assert self.held and not self.autocommit
            db.inserts.append("dispatch")
            self.row = self.dispatch = dict(task_id=args[0], status="pending", remote_task_id=None,
                                            config=json.loads(args[4]))
        else:
            assert "UPDATE infra.compute_nodes" in sql and self.autocommit


@pytest.fixture
def admission(incident, monkeypatch):
    from backend.services import dispatch_service as dispatch
    from backend.services.dataset_release import active_task_binding
    from backend.services.quantevolver import task_admission
    from backend.services.quantevolver import monthly_factor_plan as monthly

    root, state, original, task, client = incident
    original["status"] = "failed"
    prior = task["payload"]
    binding = prior["monthly_binding"]["dataset_binding"]
    original["config"]["dataset_binding"] = binding
    db = AdmissionStore(monkeypatch, original)
    service = dispatch.DispatchService()
    monkeypatch.setattr(service, "get_node", lambda _: {"node_id": "node", "api_base_url": "isolated"})
    monkeypatch.setattr(service, "get_task", lambda _: original)
    for method in ("_add_event", "_update_task_fields", "_start_collector", "publish_task_observation"):
        monkeypatch.setattr(service, method, Mock())
    monkeypatch.setattr(dispatch, "ComputeNodeClient", lambda url: client)
    monkeypatch.setattr(dispatch, "_freeze_dispatch_dataset_binding", lambda **kwargs: binding)
    monkeypatch.setattr(dispatch, "require_frozen_dataset_task_binding", lambda value, **kwargs: value)
    # Legacy monthly creates now also exercise the pinned candidate admission.
    # Keep this transaction fixture offline. Real protocol negatives live in the G13/G14 suite.
    monkeypatch.setattr(active_task_binding, "require_frozen_dataset_task_binding", lambda value, **kw: value)
    monkeypatch.setattr(task_admission, "observe_node", AsyncMock(return_value=dict(
        online=True, handler_available=True, dataset_readable=True, manifest_match=True, code_match=True,
        cpu_count=24, memory_available_mb=56000, storage_writable=True, readback_verified=True, consumer_ready=True)))
    monkeypatch.setattr(dispatch, "frozen_dataset_environment", lambda value: {
        "QE_QLIB_DATA_PATH": "/q", "RDAGENT_FACTOR_DATA_WSL": "/f"})
    monkeypatch.setattr(monthly, "verify_worker", lambda payload: None)

    async def create(request):
        # The call boundary must see its own durable row, never a tentative insert.
        assert any(row["config"]["payload"]["task_id"] == request["payload"]["task_id"] for row in db.pending)
        db.remote.append(request["payload"])
        return {"task": {"id": 287}}

    client.create_task = AsyncMock(side_effect=create)

    def submit(worker, retry):
        payload = dict(prior, task_id=worker, resumed_from_task_id="dispatch" if retry else None)
        return asyncio.run(service.create_and_submit_task(dict(
            task_name="fixture", task_type="official_factor_full_compute", node_id="node",
            dataset_binding=binding, payload=payload)))

    return db, service, submit


@pytest.fixture
def failed_second(admission, incident, monkeypatch):
    """Reproduce deployed recovery.json and 287's unindexed, unbound progress."""
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    root, state, original, task, client = incident
    db, service, _ = admission
    asyncio.run(recovery.reconcile_orphan(client, original, state, recovery.runtime_manifest))
    prior = task["payload"]
    second = dict(prior, task_id="retry-worker", resume_attempt_id="worker", resumed_from_task_id="dispatch",
                  end_date="2026-01-02")
    asyncio.run(recovery.verify_retry(client, original, prior, second))
    assert recovery.claim(second) == (root, None)
    receipt = batch.OfficialFactorComputeProgressReceipt("retry-worker")
    receipt._path = root / "checkpoints/retry-worker.progress.json"
    receipt.roster_digest = recovery.INCIDENT["roster"]
    monkeypatch.setattr(scope, "last_proof", dict(running_workers=0, additional_workers=0, effective_max_workers=0))
    receipt.observe(dict(type="factor_plan_ready", eligible_count=606))
    receipt.observe(dict(type="base_cache_loaded"))
    receipt.observe(dict(type="worker_admission_denied"))
    monkeypatch.setattr(scope, "last_proof", None)
    assert json.loads(receipt._path.read_bytes())["frozen_batch"] is None
    monkeypatch.setattr(recovery, "LEGACY_RETRY", dict(
        worker="retry-worker", dispatch="second", remote="287", progress=recovery.sha(receipt._path.read_bytes()),
        recovery=recovery.sha((root.parent / "recovery.json").read_bytes())))
    db.ancestors["dispatch"] = deepcopy(original)
    db.source = dict(original, task_id="second", remote_task_id="287", config=dict(original["config"], payload=second))
    monkeypatch.setattr(service, "get_task", lambda key: deepcopy(
        db.source if key == db.source["task_id"] else db.ancestors.get(key)))
    native = dict(id=287, status="fail", payload=dict(deepcopy(second), handler_task_type=scope.guard.OFFICIAL))
    result = dict(task_id="287", worker_task_id="retry-worker", returncode=1, success=False)
    db.native = {"286": task, "287": native}
    db.results = {"286": [], "287": [result]}
    client.get_scheduler_task = AsyncMock(side_effect=lambda remote: {"task": db.native[remote]})
    client.get_scheduler_results = AsyncMock(side_effect=lambda remote: {"items": db.results[remote]})

    async def create(request):
        assert len(db.pending) == 1
        db.remote.append(request["payload"])
        remote = int(db.source["remote_task_id"]) + 1
        db.pending[0]["remote_task_id"] = str(remote)
        return {"task": {"id": remote}}

    client.create_task = AsyncMock(side_effect=create)
    return root, db, service, client, second, native, result


@pytest.fixture
def retry_route(failed_second, monkeypatch):
    from backend.routers import quantevolver as route
    from backend.services.quantevolver import official_factor_full_compute_dispatch_service as full

    _, db, service, _, second, _, _ = failed_second
    monkeypatch.setattr(route, "_load_factor_cache_dispatch_task_detail", lambda *a, **kw: dict(
        **db.source, dispatch_payload=db.source["config"]["payload"]))
    monkeypatch.setattr(route, "_retry_factor_names_from_terminal_task", lambda detail: ([], "unavailable"))
    eligible = MagicMock()
    eligible.__enter__.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = [
        (name,) for name in second["factor_names"]]
    monkeypatch.setattr(route, "get_conn", lambda: eligible)
    monkeypatch.setattr(route, "_active_cache_tasks", {})
    monkeypatch.setattr(route, "_invalidate_cache_meta", Mock())
    monkeypatch.setattr(full, "DispatchService", lambda: service)
    return lambda: route.factor_cache_retry_failed(db.source["task_id"], route.FactorCacheRetryFailedRequest(workers=2))


@pytest.mark.parametrize("change", [
    "running", "controller", "result_missing", "returncode", "native_worker", "result_worker", "lineage",
    "ancestor", "business", "recovery", "progress", "extra", "first", "meta", "single", "published", "gap",
])
def test_multi_retry_409(failed_second, retry_route, change):
    from fastapi import HTTPException

    root, db, _, client, second, native, result = failed_second
    if change == "running":
        native["status"] = "running"
    elif change == "controller":
        db.source["status"] = "running"
    elif change == "result_missing":
        db.results["287"] = []
    elif change == "returncode":
        result["returncode"] = 0
    elif change == "native_worker":
        native["payload"]["task_id"] = "foreign"
    elif change == "result_worker":
        result["worker_task_id"] = "foreign"
    elif change == "lineage":
        native["payload"]["zero_base"] = {}
    elif change == "ancestor":
        db.ancestors["dispatch"]["status"] = "running"
    elif change == "business":
        db.original_job = False
    elif change in ("recovery", "progress", "first"):
        path = {"recovery": root.parent / "recovery.json", "progress": root / "checkpoints/retry-worker.progress.json",
                "first": root / "checkpoints/worker.progress.json"}[change]
        path.write_bytes(path.read_bytes() + b" ")
    else:
        path = {"extra": root / "checkpoints/other.progress.json", "meta": root / "_meta.json",
                "single": root / "single/partial", "published": root.parent / "published.json",
                "gap": root.parent / "recovery.3.json"}[change]
        path.write_text("{}")
    with pytest.raises(HTTPException) as error:
        retry_route()
    assert error.value.status_code == 409
    assert not db.pending and not db.remote and not (root.parent / "recovery.2.json").exists()
    client.create_task.assert_not_awaited()


def _next_failed_attempt(failed_second, retry_route):
    """Run the route and the worker claim, then simulate the next empty failed exit."""
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    root, db, _, client, *_ = failed_second
    response = retry_route()
    assert response["ok"] and db.inserts == ["job", "dispatch"]
    row, = db.pending
    payload, = db.remote
    remote = row["remote_task_id"]
    assert row["task_id"] == response["task_id"]
    assert db.jobs[-1][0] == row["task_id"]
    receipt_summary = json.loads(db.jobs[-1][-1])
    assert receipt_summary["resumed_from_task_id"] == db.source["task_id"]
    assert receipt_summary["job_type"] == "factor_retry_admission"
    assert recovery.claim(payload) == (root, None)
    worker = payload["task_id"]
    receipt = batch.OfficialFactorComputeProgressReceipt(worker)
    receipt._path = root / "checkpoints" / f"{worker}.progress.json"
    receipt.frozen_batch = recovery.frozen(payload)
    receipt.roster_digest = recovery.INCIDENT["roster"]
    receipt.observe(dict(type="factor_plan_ready", eligible_count=606))
    db.ancestors[db.source["task_id"]] = db.source
    db.source = dict(db.source, task_id=row["task_id"], config=row["config"], remote_task_id=remote)
    db.native[remote] = dict(id=int(remote), status="fail", payload=payload)
    db.results[remote] = [dict(task_id=remote, worker_task_id=worker, returncode=1, success=False)]
    for calls in (db.pending, db.remote, db.inserts, db.rechecks):
        calls.clear()
    for method in (client.get_scheduler_task, client.get_scheduler_results, client.create_task):
        method.reset_mock()


def _assert_rejected_before_insert(failed_second, retry_route):
    from fastapi import HTTPException

    root, db, _, client, *_ = failed_second
    committed = list(db.jobs)
    before = {p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()}
    with pytest.raises(HTTPException) as error:
        retry_route()
    assert error.value.status_code == 409
    assert not db.inserts and db.jobs == committed and not db.pending and not db.remote
    client.create_task.assert_not_awaited()
    assert before == {p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()}


@pytest.mark.parametrize("remote", ["286", "287", "288"])
@pytest.mark.parametrize("change", ["running", "unknown", "missing", "read_error", "foreign_worker"])
def test_ancestor_native_evidence_required(failed_second, retry_route, remote, change):
    _, db, _, client, *_ = failed_second
    while int(db.source["remote_task_id"]) <= int(remote):
        _next_failed_attempt(failed_second, retry_route)
    if change == "read_error":
        def read(key):
            if key == remote:
                raise TimeoutError("unavailable")
            return {"task": db.native[key]}
        client.get_scheduler_task.side_effect = read
    elif change == "foreign_worker":
        db.native[remote]["payload"]["task_id"] = "other"
    elif change == "missing":
        db.native[remote] = None
    else:
        db.native[remote]["status"] = change
    _assert_rejected_before_insert(failed_second, retry_route)
    client.get_scheduler_task.assert_any_await(remote)


@pytest.mark.parametrize("change", ["process", "pid", "log", "ledger", "unexpected_result"])
def test_286_ancestor_still_requires_idle_and_original_ledger(failed_second, retry_route, incident, change):
    from backend.scripts import inspect_custom_compute_orphan_wsl as probe

    _, state, _, _, client = incident
    if change == "process":
        probe.restored_and_idle.side_effect = RuntimeError("live")
    elif change == "pid":
        (state / "logs/_pids/286.pid.json").touch()
    elif change == "log":
        (state / "logs/286.log").write_bytes(b"changed")
    elif change == "ledger":
        (state / "data/tasks.jsonl").write_bytes(b"")
    else:
        failed_second[1].results["286"] = [{"task_id": "286"}]
    _assert_rejected_before_insert(failed_second, retry_route)
    client.get_scheduler_results.assert_any_await("286")


@pytest.mark.parametrize("change", ["missing", "duplicate", "foreign", "no_worker", "success", "exit", "lineage"])
def test_fourth_attempt_requires_287_failed_exit(failed_second, retry_route, change):
    _next_failed_attempt(failed_second, retry_route)
    _, db, _, client, _, native, result = failed_second
    if change == "missing":
        db.results["287"].clear()
    elif change == "duplicate":
        db.results["287"].append(result.copy())
    elif change == "foreign":
        result["worker_task_id"] = "other"
    elif change == "no_worker":
        del result["worker_task_id"]
    elif change == "success":
        result["success"] = True
    elif change == "exit":
        result["returncode"] = 0
    else:
        native["payload"]["zero_base"]["progress"] = "0" * 64
    _assert_rejected_before_insert(failed_second, retry_route)
    client.get_scheduler_task.assert_any_await("287")
    if change != "lineage":
        client.get_scheduler_results.assert_any_await("287")


@pytest.mark.parametrize("change", ["extra_root", "missing", "progress", "version", "previous_recovery", "ancestors",
                                    "matched_tamper", "locked_progress", "locked_remote", "locked_binding"])
def test_ancestor_entry_proof_matches_disk_under_lock(failed_second, retry_route, change):
    _next_failed_attempt(failed_second, retry_route)
    _, db, _, _, _, native, _ = failed_second
    prior = db.ancestors["second"]["config"]["payload"]
    if change == "extra_root":
        db.ancestors["dispatch"]["config"]["payload"]["zero_base"] = {}
    elif change == "missing":
        del prior["zero_base"]
    elif change == "locked_progress":
        db.before_lock = lambda: prior["zero_base"].update(progress="0" * 64)
    elif change == "locked_remote":
        db.before_lock = lambda: db.ancestors["second"].update(remote_task_id="999")
    elif change == "locked_binding":
        db.before_lock = lambda: db.ancestors["second"]["config"].update(dataset_binding={})
    elif change == "matched_tamper":
        prior["zero_base"]["progress"] = native["payload"]["zero_base"]["progress"] = "0" * 64
    else:
        prior["zero_base"][change] = [] if change == "ancestors" else "0" * 64
    _assert_rejected_before_insert(failed_second, retry_route)
    if change == "matched_tamper":
        assert not db.rechecks and not db.rollbacks  # verified against disk before opening the transaction
    if change.startswith("locked_"):
        assert db.rechecks == ["job", "ancestor", "ancestor"] and db.rollbacks == 1


@pytest.mark.parametrize("change", ["previous_recovery", "ancestors", "remote", "worker_result"])
def test_fifth_attempt_checks_nonlegacy_ancestor(failed_second, retry_route, change):
    _, db, _, _, *_ = failed_second
    _next_failed_attempt(failed_second, retry_route)
    third = db.source
    _next_failed_attempt(failed_second, retry_route)
    if change == "remote":
        db.before_lock = lambda: third.update(remote_task_id="999")
    elif change == "worker_result":
        del db.results["288"][0]["worker_task_id"]
    else:
        proof = third["config"]["payload"]["zero_base"]
        proof[change] = [] if change == "ancestors" else "0" * 64
        db.native["288"]["payload"]["zero_base"] = deepcopy(proof)
    _assert_rejected_before_insert(failed_second, retry_route)


def test_287_preview_verifies_original_chain_without_claim_or_transaction(failed_second):
    root, db, service, client, second, native, _ = failed_second
    before = {p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()}
    payload = dict(second, task_id="third", resumed_from_task_id="second")
    request = dict(task_type="official_factor_full_compute", node_id="node", payload=payload)
    for _ in range(2):
        plan = asyncio.run(service.plan_task(request))
        assert plan["legacy_monthly"] and plan["pinned"] and plan["selected_node_id"] == "node", plan
        assert len(plan["candidates"]) == 1 and plan["candidates"][0]["admitted"]
    assert [c.args[0] for c in client.get_scheduler_task.await_args_list][-4:] == ["287", "286"] * 2
    native["status"] = "running"
    assert asyncio.run(service.plan_task(request))["selected_node_id"] is None
    assert not db.transactions and not db.pending and not db.remote and not db.jobs
    assert {p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()} == before
    client.create_task.assert_not_awaited()


@pytest.mark.parametrize("field", [None, "logical_binding_digest", "logical_roster", "source_cache",
                                   "host_runtime_binding"])
def test_287_nullable_identity_through_lock_and_worker(failed_second, field):
    from backend.services.quantevolver import factor_identity

    root, db, service, client, second, _, _ = failed_second
    payload = dict(second, task_id="third", resumed_from_task_id="second")
    if field:
        payload[field] = None
    before = deepcopy(payload)
    source = deepcopy(db.source)
    request = dict(task_type="official_factor_full_compute", node_id="node", payload=payload, task_name="offline")
    plan = asyncio.run(service.plan_task(request))
    assert plan["legacy_monthly"] and plan["selected_node_id"] == "node"
    asyncio.run(service.create_and_submit_task(request))
    assert db.rechecks == ["job", "ancestor", "source"]
    assert [c.args[0] for c in client.get_scheduler_task.await_args_list][-4:] == ["287", "286"] * 2
    sent, = db.remote
    assert not set(sent).intersection(factor_identity.OPTIONAL_IDENTITY)
    assert sent["zero_base"]["ancestors"][0]["worker"] == "worker"
    assert factor_identity.cache_plan(sent) == factor_identity.cache_plan(before) == second["monthly_binding"]
    assert db.source == source and payload == before
    assert not (root.parent / "recovery.2.json").exists()


@pytest.mark.parametrize("drift", [
    {"logical_binding_digest": "e" * 64}, {"logical_roster": {"other": ["different"]}},
    {"host_runtime_binding": {"node_id": "node", "binding_sha256": "a"*64}},
    {"source_cache": {"source_attempt_id": "other"}}, {"logical_binding_digest": ""}, {"logical_roster": {}},
])
def test_287_drift_cannot_skip_native_ancestors_or_conflicts(failed_second, monkeypatch, drift):
    from backend.services.quantevolver import factor_compute_preflight as checks, factor_identity
    from backend.services.quantevolver.task_admission import AdmissionError

    _, db, service, client, second, _, _ = failed_second
    payload = dict(second, task_id="third", resumed_from_task_id="second", **drift)
    request = dict(task_type="official_factor_full_compute", node_id="node", payload=payload, task_name="offline")
    observed = Mock(wraps=checks.active_compute)
    monkeypatch.setattr(checks, "active_compute", observed)
    plan = asyncio.run(service.plan_task(request))
    assert plan["legacy_monthly"] and plan["pinned"] and plan["selected_node_id"] is None
    assert "legacy_retry_identity_mismatch" in {b["code"] for b in plan["candidates"][0]["blockers"]}
    observed.assert_called_once()
    assert not factor_identity.monthly_identity(observed.call_args.args[1])
    assert [c.args[0] for c in client.get_scheduler_task.await_args_list][-2:] == ["287", "286"]
    with pytest.raises(AdmissionError, match="no_verified_execution_node"):
        asyncio.run(service.create_and_submit_task(request))
    with pytest.raises(factor_identity.BindingConflict):
        factor_identity.cache_plan(payload)
    assert not db.transactions and not db.pending and not db.remote
    client.create_task.assert_not_awaited()


def test_286_287_retry_route_and_transaction_race(failed_second, retry_route):
    _assert_retry_race(failed_second, retry_route, 3)


def test_fourth_retry_route_and_transaction_race(failed_second, retry_route):
    _next_failed_attempt(failed_second, retry_route)
    _assert_retry_race(failed_second, retry_route, 4)


def _assert_retry_race(failed_second, retry_route, attempt):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from fastapi import HTTPException

    root, db, _, client, second, _, _ = failed_second
    before = {p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()}
    db.barrier = Barrier(2)
    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = [pool.submit(retry_route) for _ in range(2)]
    winner, = [f.result() for f in attempts if f.exception() is None]
    conflict, = [f.exception() for f in attempts if f.exception() is not None]
    assert isinstance(conflict, HTTPException) and conflict.status_code == 409
    assert winner["ok"] and winner["retry_factor_count"] == 606 and winner["recovery_source"] == "verified_zero_base"
    assert db.rechecks == ["job"] + ["ancestor"] * (attempt - 2) + ["source"]
    for method in (client.get_scheduler_task, client.get_scheduler_results):
        assert sorted(c.args[0] for c in method.await_args_list) == sorted(list(db.native) * 2)
    assert len(db.remote) == len(db.pending) == 1 and db.rollbacks == 1
    assert db.remote[0]["factor_names"] == second["factor_names"]
    client.create_task.assert_awaited_once()
    assert recovery.claim(db.remote[0]) == (root, None)
    claim = json.loads((root.parent / f"recovery.{attempt - 1}.json").read_bytes())
    assert claim["dispatch"] == db.source["task_id"]
    assert claim["calc_batch_id"] == json.loads((root.parent / "recovery.json").read_bytes())["calc_batch_id"]
    assert all(p.read_bytes() == data for p, data in before.items())


@pytest.mark.parametrize("entry", ["ordinary", "schedule", "force"])
def test_after_287_only_verified_retry_can_continue(failed_second, monkeypatch, entry):
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver import factor_metrics_scheduler as scheduler
    from backend.services.quantevolver import official_factor_full_compute_dispatch_service as full

    root, db, service, client, second, _, _ = failed_second
    monkeypatch.setattr(checks, "current_plan", lambda options: second["monthly_binding"])
    catalog = [dict(id=i, factor_name=name, code_text_hash=str(i), is_available=True)
               for i, name in enumerate(second["factor_names"])]
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **kw: catalog)
    monkeypatch.setattr(scheduler, "get_conn", lambda: pytest.fail("no separate job insert"))
    if entry == "schedule":
        instance = scheduler.FactorMetricsScheduler()
        instance._dispatch_service = service
        result = instance._scheduled_run("schedule-1", "factor_metrics_compute", {})
    else:
        result = full.OfficialFactorFullComputeDispatchService(service).submit(
            factor_names=None, factor_data_dir=None, node_id="node", force=entry == "force")
    assert result["status"] == "busy" and result["task_id"] == "second"
    client.create_task.assert_not_awaited()
    assert not db.jobs and not db.pending and not (root.parent / "recovery.2.json").exists()


def test_third_worker_records_bound_progress_before_pit(failed_second, monkeypatch):
    from backend.services.quantevolver import monthly_factor_plan as monthly
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    root, db, service, client, second, _, _ = failed_second
    third = dict(second, task_id="third", resumed_from_task_id="second", resume_attempt_id="retry-worker")
    asyncio.run(recovery.verify_retry(client, db.source, second, third, get_dispatch=service.get_task))
    monkeypatch.setenv("AISTOCK_DATASET_BINDING_SHA256", "a" * 64)
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda _: None)
    universe = Mock()
    universe.metadata.side_effect = RuntimeError("stop before PIT")
    monkeypatch.setattr(monthly, "verify_worker", lambda _: universe)
    monkeypatch.setattr(batch, "_code_hash", str)
    worker = batch.OfficialFactorBatchComputeService()
    worker._eligibility_service = Mock()
    worker._eligibility_service.list_eligible_factors.return_value = [
        dict(id=i, factor_name=name, code_text=str(i)) for i, name in enumerate(second["factor_names"])]
    with pytest.raises(RuntimeError, match="stop before PIT"):
        worker.compute(third)
    progress = json.loads((root / "checkpoints/third.progress.json").read_bytes())
    assert progress["total_factors"] == 606 and progress["frozen_batch"] == recovery.frozen(second)
    assert recovery.inspect_empty(third, "third")[0] == root


def test_same_generation_atomic_claim_and_fourth_attempt(failed_second, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from uuid import UUID
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    root, db, service, client, second, _, _ = failed_second
    before = {p: p.read_bytes() for p in [root.parent / "recovery.json", *(root / "checkpoints").iterdir()]}
    third = dict(second, task_id="third", resumed_from_task_id="second", resume_attempt_id="retry-worker")
    asyncio.run(recovery.verify_retry(client, db.source, second, third, get_dispatch=service.get_task))
    proof = third["zero_base"]
    assert proof["previous_recovery"] == recovery.LEGACY_RETRY["recovery"]
    for duplicate in ("WORKER", "retry-worker"):
        with pytest.raises(ValueError):
            recovery.claim(dict(third, task_id=duplicate))
    barrier = Barrier(2)
    inspect = recovery.inspect_empty

    def inspect_together(*args):
        evidence = inspect(*args)
        barrier.wait(timeout=5)
        return evidence

    with monkeypatch.context() as race:
        race.setattr(recovery, "inspect_empty", inspect_together)
        with ThreadPoolExecutor(max_workers=2) as pool:
            attempts = [pool.submit(recovery.claim, dict(third, task_id=key)) for key in ("third", "other")]
    assert sum(f.exception() is None for f in attempts) == 1
    assert sum(isinstance(f.exception(), FileExistsError) for f in attempts) == 1
    record = json.loads((root.parent / "recovery.2.json").read_bytes())
    assert record["worker"] == "retry-worker" and record["calc_batch_id"] == str(UUID(root.parent.name))
    third["task_id"] = record["attempt"]
    with pytest.raises(ValueError):
        recovery.claim(third)
    receipt = batch.OfficialFactorComputeProgressReceipt(third["task_id"])
    receipt._path = root / "checkpoints" / (third["task_id"] + ".progress.json")
    receipt.frozen_batch = recovery.frozen(third)
    receipt.roster_digest = recovery.INCIDENT["roster"]
    receipt.observe(dict(type="factor_plan_ready", eligible_count=606))
    source = dict(db.source, task_id="third-dispatch", remote_task_id="288")
    db.native["288"] = dict(id=288, status="fail", payload=third)
    db.results["288"] = [dict(task_id="288", worker_task_id=third["task_id"], returncode=1, success=False)]
    fourth = dict(third, task_id="fourth", resumed_from_task_id="third-dispatch", resume_attempt_id=third["task_id"])
    asyncio.run(recovery.verify_retry(client, source, third, fourth, get_dispatch=service.get_task))
    assert recovery.claim(fourth) == (root, None)
    latest = json.loads((root.parent / "recovery.3.json").read_bytes())
    assert latest["previous_recovery"] == recovery.sha((root.parent / "recovery.2.json").read_bytes())
    assert latest["calc_batch_id"] == record["calc_batch_id"] and latest["attempt"] == "fourth"
    assert all(p.read_bytes() == data for p, data in before.items())
    assert list(root.parent.parent.iterdir()) == [root.parent]


@pytest.mark.parametrize("entry", ["ordinary", "schedule", "force", "retry-failed"])
@pytest.mark.parametrize("native", ["running", "unknown", "fail"])
def test_unresolved_full_batch_all_entrypoints(admission, incident, monkeypatch, entry, native):
    from backend.routers import quantevolver as route
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver import factor_metrics_scheduler as scheduler
    from backend.services.quantevolver import official_factor_full_compute_dispatch_service as full

    root, state, original, task, client = incident
    db, service, submit = admission
    prior = task["payload"]
    task["status"] = native
    if native == "unknown":
        client.get_scheduler_task.return_value = {"task": None}
    if native == "fail":
        # An API-only fail without the matching disk transition is insufficient.
        task["updated_at"] = "2026-12-28T15:00:00+08:00"
    bound = dict(prior, start_date="2026-01-01", backtest_end="2026-01-02", end_date="2026-01-02",
                 factor_data_dir="/f", qlib_bin_path="/q", universe_key="formal")
    if entry == "retry-failed":
        monkeypatch.setattr(route, "_load_factor_cache_dispatch_task_detail", lambda *args, **kw: dict(
            status="failed", node_id="node", remote_task_id="286", dispatch_payload=bound))
        monkeypatch.setattr(route, "_retry_factor_names_from_terminal_task", lambda detail: ([], "unavailable"))
        eligible = MagicMock()
        eligible.__enter__.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = [
            (name,) for name in prior["factor_names"]]
        monkeypatch.setattr(route, "get_conn", lambda: eligible)
        monkeypatch.setattr(full, "DispatchService", lambda: service)
        with pytest.raises(route.HTTPException) as error:
            route.factor_cache_retry_failed("dispatch", route.FactorCacheRetryFailedRequest(workers=1))
        assert error.value.status_code == 409 and "dispatch" in error.value.detail
        client.get_scheduler_task.assert_awaited_once_with("286")
    else:
        monkeypatch.setattr(checks, "current_plan", lambda options: prior["monthly_binding"])
        catalog = [dict(id=i, factor_name=name, code_text_hash=str(i), is_available=True)
                   for i, name in enumerate(prior["factor_names"])]
        monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **kw: catalog)
        monkeypatch.setattr(scheduler, "get_conn", lambda: pytest.fail("no separate job insert"))
        if entry == "schedule":
            instance = scheduler.FactorMetricsScheduler()
            instance._dispatch_service = service
            result = instance._scheduled_run("schedule-1", "factor_metrics_compute", {})
        else:
            result = full.OfficialFactorFullComputeDispatchService(service).submit(
                factor_names=None, factor_data_dir=None, node_id="node", force=entry == "force")
        assert result["status"] == "busy" and result["task_id"] == "dispatch"
        assert not result["ok"] and len(result["pending"]) == 606
        client.get_scheduler_task.assert_not_awaited()
        # A stale controller preflight cannot bypass the transactional second check.
        with pytest.raises(checks.ComputeConflict, match="dispatch"):
            submit("ordinary", False)
    assert not db.pending and not db.jobs and not db.remote
    client.create_task.assert_not_awaited()
    assert list(root.parent.parent.iterdir()) == [root.parent]
    assert not (root.parent / "recovery.json").exists()


@pytest.mark.parametrize("mode", ["retry_retry", "ordinary_retry", "rollback"])
def test_transactional_submission_race(admission, incident, mode):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from uuid import UUID
    from backend.services.quantevolver.factor_compute_preflight import ComputeConflict

    root, state, original, task, client = incident
    db, service, submit = admission
    asyncio.run(recovery.reconcile_orphan(client, original, state, recovery.runtime_manifest))
    db.barrier = Barrier(2)
    db.fail_first = mode == "rollback"
    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = [pool.submit(submit, "A", True), pool.submit(submit, "B", mode != "ordinary_retry")]
    winners = [future.result() for future in attempts if not future.exception()]
    errors = [future.exception() for future in attempts if future.exception()]
    assert len(db.transactions) == 2 and len(winners) == len(errors) == 1
    assert isinstance(errors[0], RuntimeError if mode == "rollback" else ComputeConflict)
    if mode == "rollback":
        assert str(errors[0]) == "commit interrupted"
    assert db.rollbacks == 1 and not db.lock.locked()
    assert len(db.pending) == len(db.remote) == 1
    assert db.rechecks == ["job", "source"] * (2 if mode == "rollback" else 1)
    assert winners[0]["task_id"] == db.pending[0]["task_id"]
    assert winners[0]["remote_task_id"] == "287"
    assert db.remote[0]["zero_base"]["version"] == root.parent.name
    assert recovery.claim(db.remote[0]) == (root, None)
    receipt = json.loads((root.parent / "recovery.json").read_bytes())
    assert receipt["calc_batch_id"] == str(UUID(root.parent.name))
    assert receipt["worker"] == "worker" and receipt["attempt"] == db.remote[0]["task_id"]
    assert len(list(root.parent.parent.iterdir())) == 1
    client.create_task.assert_awaited_once()


def test_unpublished_workspace_fences_worker_without_dispatch_row(admission, incident, monkeypatch):
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    db, service, submit = admission
    root, _, _, task, _ = incident
    db.source = None
    prior = task["payload"]
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda _: None)
    monkeypatch.setenv("AISTOCK_DATASET_BINDING_SHA256", "a" * 64)
    with pytest.raises(checks.ComputeConflict, match="unpublished"):
        submit("ordinary", False)
    with pytest.raises(checks.ComputeConflict, match="unpublished"):
        batch.OfficialFactorBatchComputeService().compute(dict(
            prior, task_id="ordinary", force=True, factor_names=prior["factor_names"][::-1]))
    assert not db.pending and not db.remote and list(root.parent.parent.iterdir()) == [root.parent]


def test_other_binding_and_delta_are_independent(admission, incident):
    from backend.services.quantevolver import factor_compute_preflight as checks

    _, _, _, task, _ = incident
    prior = task["payload"]
    rotated = dict(prior["monthly_binding"], binding_digest="c" * 64)
    assert checks.active_compute(rotated, dict(prior, monthly_binding=rotated)) is None
    delta = dict(prior, factor_names=["f0"], definitions={"0": prior["definitions"]["0"]})
    assert checks.active_compute(prior["monthly_binding"], delta) is None


def test_schedule_delta_commits_job_and_dispatch_together(admission, incident, monkeypatch):
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver import factor_metrics_scheduler as scheduler

    db, service, _ = admission
    prior = incident[3]["payload"]
    monkeypatch.setattr(checks, "current_plan", lambda options: prior["monthly_binding"])
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **kw: [
        dict(id=0, factor_name="f0", code_text_hash="0", is_available=True)])
    instance = scheduler.FactorMetricsScheduler()
    instance._dispatch_service = service
    instance._executor = Mock()
    instance._tracker = Mock()
    instance._update_job_status = Mock()
    monkeypatch.setattr(scheduler, "get_conn", lambda: pytest.fail("separate job transaction"))
    options = {"node_id": "node", "factor_names": ["f0"]}
    db.fail_first = True
    with pytest.raises(RuntimeError, match="commit interrupted"):
        instance.submit_job(None, "factor_metrics_compute", options)
    assert db.rollbacks == 1 and not db.jobs and not db.pending and not db.remote and not db.lock.locked()
    service.publish_task_observation.assert_not_called()
    result = instance.submit_job(None, "factor_metrics_compute", options)
    assert result["ok"] and len(db.jobs) == len(db.pending) == len(db.remote) == 1
    assert db.jobs[0][0] == db.remote[0]["task_id"] == result["job_id"]
    assert json.loads(db.jobs[0][2])["dispatch_task_id"] == db.pending[0]["task_id"]
    assert db.remote[0]["factor_names"] == ["f0"]


def test_indexed_subset_still_retries_after_earlier_same_subset_failure(admission, incident, monkeypatch):
    from backend.services.quantevolver import factor_compute_preflight as checks

    db, service, _ = admission
    root, _, original, native, client = incident
    prior = native["payload"]
    # This indexed attempt and its ancestor are unrelated to the unindexed incident.
    monkeypatch.setitem(recovery.INCIDENT, "dispatch", "other-dispatch")
    monkeypatch.setitem(recovery.INCIDENT, "worker", "other-worker")
    monkeypatch.setitem(recovery.INCIDENT, "binding", "b" * 64)
    prior["factor_names"] = ["f0"]
    native["status"] = "fail"
    checks.stage_metrics(prior["monthly_binding"], root, ["f0"], [], root.parent.name, "worker")
    # The failed ancestor is returned only if the failed-batch predicate is enabled.
    db.ancestors["ancestor"] = dict(original, task_id="ancestor")
    payload = dict(prior, task_id="new-subset", resumed_from_task_id="dispatch")
    result = asyncio.run(service.create_and_submit_task(dict(
        task_name="fixture", task_type="official_factor_full_compute", node_id="node",
        dataset_binding=prior["monthly_binding"]["dataset_binding"], payload=payload)))
    assert result["remote_task_id"] == "287" and len(db.pending) == len(db.remote) == 1
    assert db.remote[0]["resume_attempt_id"] == "worker" and "zero_base" not in db.remote[0]
    client.get_scheduler_results.assert_not_awaited()


@pytest.mark.parametrize("used,windows,error", [
    (33_926_344_704, 70 * G, "custom_compute_insufficient_headroom"),
    (20 * G, int(14.17 * G), "windows_physical_memory_below_watermark"),
    (20 * G, 20 * G - 1, "windows_physical_memory_below_watermark"),
    (20 * G, 53 * G - 1, "windows_projected_headroom_insufficient"),
    (20 * G, None, "windows_physical_memory_unverified"),
    (20 * G, 53 * G, None),
])
def test_288_factor_preflight_and_runtime_share_limits(monkeypatch, used, windows, error):
    from backend.services.quantevolver import task_admission as admission

    def physical():
        if windows is None:
            raise OSError("host unavailable")
        return windows

    monkeypatch.setattr(scope, "windows_available", physical)
    plan = dict(projected_current_bytes=used)
    snapshot = dict(training_memory=G, training_swap=0, available=56 * G)
    proof = scope.factor_preflight(plan, snapshot, 1)
    task = "official_factor_full_compute"
    spec = admission.requirements(task, dict(workers=1))
    assert spec["required_memory_mb"] == 45056
    evidence = dict(cpu_count=24, memory_available_mb=56 * 1024, factor_headroom=proof,
                    online=True, handler_available=True, dataset_readable=True, manifest_match=True,
                    code_match=True, storage_writable=True, readback_verified=True, consumer_ready=True)
    candidate = admission.evaluate_candidate(dict(node_id=admission.LOCAL), spec, evidence)
    assert candidate["executable_verified"] == candidate["admitted"] == (error is None)
    assert candidate["publish_readback_ready"]
    assert proof["windows_floor_bytes"] == 16 * G and proof["windows_start_bytes"] == 20 * G
    assert proof["estimated_worker_peak_bytes"] == 12 * G
    assert proof["net_headroom_bytes"] == 40 * G - used - 4 * G - G
    if error:
        assert [item["code"] for item in candidate["blockers"]] == [error]
    if used == 33_926_344_704:
        job = dict(max=40 * G, current=used, stat=dict(anon=24_755_208_192),
                   clean_inactive_file_estimate_bytes=8_885_256_192)
        actual = scope.budget(job, proof["parent"], 56 * G - used, 1, 4 * G, 12 * G)
        assert actual["net_headroom_bytes"] == proof["net_headroom_bytes"] == 3_654_619_136
        assert actual["additional_workers"] == proof["additional_workers"] == 0


def test_projected_read_reserved_in_addition_to_real_worker(headroom, monkeypatch):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    job, host = headroom
    host.return_value = {"available": 55 * G}
    monkeypatch.setattr(scope, "_peak", 40 * G)
    (job / "memory.max").write_text(str(40 * G))
    (job / "memory.swap.max").write_text(str(24 * G))
    monkeypatch.setattr(scope, "windows_available", lambda: 64 * G)
    service = batch.OfficialFactorBatchComputeService()
    service._projected_worker_bytes = 8 * G
    snap = batch.ResourceSnapshot(100, 80, 0, 56000)
    (job / "memory.current").write_text(str(19 * G))
    assert service._select_batch_workers(2, snap) == 1
    assert scope.last_proof["estimated_worker_peak_bytes"] == 20 * G
    (job / "memory.current").write_text(str(19 * G + 1))
    with pytest.raises(scope.InsufficientHeadroom):
        service._select_batch_workers(1, snap)
    (job / "memory.current").write_text(str(8 * G))
    monkeypatch.setattr(scope, "windows_available", lambda: 19 * G)
    with pytest.raises(scope.InsufficientHeadroom):
        service._select_batch_workers(1, snap)
    assert scope.last_proof["windows_error"] == "windows_physical_memory_below_watermark"


def test_288_preview_reads_each_claim_and_rejects_matching_native_tamper(failed_second, retry_route):
    root, db, service, client, *_ = failed_second
    _next_failed_attempt(failed_second, retry_route)
    before = {p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()}
    prior = db.source["config"]["payload"]
    successor = dict(prior, task_id="successor", resumed_from_task_id=db.source["task_id"], workers=1)
    request = dict(task_type="official_factor_full_compute", node_id="node", payload=successor)
    result = asyncio.run(service.plan_task(request))
    assert result["selected_node_id"] == "node" and result["pinned"]
    assert [r.args[0] for r in client.get_scheduler_task.await_args_list] == ["288", "287", "286"]
    assert recovery.frozen(successor) == recovery.frozen(prior)
    assert len(successor["factor_names"]) == 606
    for payload in (db.ancestors["second"]["config"]["payload"], db.native["287"]["payload"]):
        payload["zero_base"]["progress"] = "f" * 64
    denied = asyncio.run(service.plan_task(request))
    assert denied["selected_node_id"] is None
    assert not denied["candidates"][0]["executable_verified"]
    assert not db.pending and not db.remote
    client.create_task.assert_not_awaited()
    assert before == {p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()}


def _legacy_chain(monkeypatch, tmp_path, with_roster, last):
    import pandas as pd
    from uuid import UUID
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver import official_factor_batch_compute_service as batch
    from backend.services.quantevolver.qe_eval_v2_metric_engine import EVAL_WINDOWS

    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    plan = dict(release_id="fixture", manifest_sha256="d" * 64, binding_digest="a" * 64, pit_digest="b" * 64, backtest_end="2026-11-27",
                dataset_binding=dict(node_id="wsl2-5080", binding_sha256="c" * 64))
    rows = [dict(id=i, factor_name=n, is_available=True, code_text=n,
                 code_text_hash=hashlib.sha256(n.encode()).hexdigest()[:16])
            for i, n in enumerate(["a", "b", "c"])]
    prior = None
    sealed = {}
    versions = {}
    for task, success, pending in (("286", "a", ["a", "b", "c"]), ("287", "b", ["b", "c"]),
                                   ("288", None, ["c"])):
        root, previous = checks.stage_generation(plan, prior)
        assert previous is None
        path = root / "_meta.json"
        meta = json.loads(path.read_bytes()) if prior else dict(factors={n: {"status": "error"} for n in pending})
        batch_id = str(UUID(root.parent.name))
        metrics = []
        if success:
            row = next(row for row in rows if row["factor_name"] == success)
            pd.DataFrame({"value": [1.0, 2.0]}).to_parquet(root / "single" / f"{success}.parquet")
            meta["factors"][success] = dict(
                status="ok", factor_id=str(row["id"]), code_hash=row["code_text_hash"],
                calc_batch_id=batch_id, binding_digest=plan["binding_digest"], window_backtest_end=plan["backtest_end"])
            metrics = [dict(factor_name=success, eval_window=w) for w in EVAL_WINDOWS]
        checks.write_index(path, meta)
        _, failed = checks.stage_metrics(plan, root, pending, metrics, batch_id, task,
                                         legacy_rows=rows if with_roster and not prior else None)
        assert failed == [name for name in pending if name != success]
        # Reproduce the original, unsealed attempt format without upgrading old receipts.
        marker = checks.attempt_path(plan, task)
        attempt = json.loads(marker.read_bytes())
        attempt.pop("meta_sha256", None)
        checks.write_index(marker, attempt)
        checks.write_index(checks.generation_root(plan) / "incomplete.json", attempt)
        meta = json.loads(path.read_bytes())
        meta.pop("producer_task_id", None)
        checks.write_index(path, meta)
        versions[task] = root.parent.name
        sealed[marker] = marker.read_bytes()
        sealed.update({p: p.read_bytes() for p in root.parent.rglob("*") if p.is_file()})
        prior = task
        if task == last:
            return plan, rows, root, versions, sealed


@pytest.mark.parametrize("with_roster", [False, True])
def test_indexed_286_287_successes_survive_empty_288_in_separate_generation(monkeypatch, tmp_path, with_roster):
    from backend.services.quantevolver import factor_compute_preflight as checks

    plan, rows, root, versions, sealed = _legacy_chain(monkeypatch, tmp_path, with_roster, "288")
    path = root / "_meta.json"
    marker = checks.attempt_path(plan, "288")
    attempt = json.loads(marker.read_bytes())

    fresh, _ = checks.stage_generation(plan, "288")
    meta = json.loads((fresh / "_meta.json").read_bytes())
    assert meta.get("logical_roster") == (checks.logical_roster(rows) if with_roster else None)
    assert meta["frozen_identity"]["pit_digest"] == plan["pit_digest"]
    for n in ("a", "b"):
        assert checks.valid_metrics(fresh, n, meta["factors"][n], verify_file=True)
        assert (fresh / "single" / f"{n}.parquet").read_bytes() == (root / "single" / f"{n}.parquet").read_bytes()
    assert meta["factors"]["c"]["status"] == "error"
    assert not (fresh / "single/c.parquet").exists()
    assert all(p.read_bytes() == raw for p, raw in sealed.items())

    from backend.services.quantevolver.factor_identity import cache_plan

    payload = dict(monthly_binding=plan, task_id="289", resume_attempt_id="288",
                   resumed_from_task_id="dispatch", factor_names=["c"])
    assert cache_plan(payload) == plan
    before = {p: hashlib.sha256(raw).digest() for p, raw in sealed.items()}
    with monkeypatch.context() as ctx:
        ctx.setattr(checks.shutil, "copytree", Mock(side_effect=AssertionError("copied an unverified source")))
        for file, change in (
            (marker, dict(version=versions["286"])),
            (marker, dict(base=versions["287"])),
            (marker, dict(failed={"c": dict(attempt["failed"]["c"], error="drift")})),
            (marker, dict(failed={"a": {}, **attempt["failed"]})),
            (path, dict(producer_generation=versions["287"])),
            (path, dict(producer_attempt="287")),
            (path, dict(producer_task_id="287")),
            (path, dict(factors={k: v for k, v in meta["factors"].items() if k != "b"})),
            (root.parent / "base.json", versions["286"]),
            (root / "single/b.parquet", "corrupt"),
            (checks.metric_path(root, "a"), {"rows": []}),
        ):
            checks.write_index(file, dict(json.loads(sealed[file]), **change)
                               if file in (marker, path) else change)
            with pytest.raises(checks.BindingConflict):
                cache_plan(payload)
            with pytest.raises(checks.BindingConflict):
                checks.stage_generation(plan, "288")
            file.write_bytes(sealed[file])
        with pytest.raises(checks.BindingConflict, match="resume_failure_mismatch"):
            checks.stage_generation(plan, "288", requested=["b"])
    assert all(hashlib.sha256(p.read_bytes()).digest() == sha for p, sha in before.items())

    copy = checks.shutil.copytree

    def corrupt_copy(src, dst, *args, **kwargs):
        output = copy(src, dst, *args, **kwargs)
        if dst.name == "single":
            (dst / "a.parquet").write_bytes(b"corrupt")
        return output

    monkeypatch.setattr(checks.shutil, "copytree", corrupt_copy)
    with pytest.raises(checks.BindingConflict, match="cache_readback_failed"):
        checks.stage_generation(plan, "288")
    assert all(hashlib.sha256(p.read_bytes()).digest() == sha for p, sha in before.items())


@pytest.mark.parametrize("drift", ["missing", "no_checkpoint", "completed", "requested", "retry",
                                   "incomplete", "attempt_completed", "incomplete_completed"])
def test_unsealed_indexed_retry_checks_native_successes_before_copy_and_lock(monkeypatch, tmp_path, drift):
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    plan, _, root, _, _ = _legacy_chain(monkeypatch, tmp_path, False, "287")
    prior = dict(task_id="287", monthly_binding=plan, factor_names=["b", "c"], definitions={})
    original = dict(task_id="dispatch", node_id="wsl2-5080", remote_task_id="7", config=dict(payload=prior))
    native = dict(id="7", status="fail", payload=deepcopy(prior))
    client = Mock(get_scheduler_task=AsyncMock(return_value=dict(task=native)))
    payload = dict(monthly_binding=plan, task_id="288", resume_attempt_id="287",
                   resumed_from_task_id="dispatch", factor_names=["c"])
    if drift != "no_checkpoint":
        worker = batch.OfficialFactorBatchComputeService()
        worker._generation_dir = root
        worker._write_checkpoint_atomic(
            task_id="287", status="failed", cfg=batch.BatchComputeConfig(["b", "c"], "fixture", "2026-01-01",
                                                                         plan["backtest_end"]),
            requested=["b", "c"], eligible_names=["b", "c"], retry_factor_names=["c"],
            results=[dict(name="b", success=True), dict(name="c", success=False)],
            db_result={}, runtime_validation={}, snapshot_promotion={},
            start_date="2026-01-01", end_date=plan["backtest_end"])
    assert asyncio.run(recovery.verify_retry(client, original, prior, payload)) == {}
    assert checks.cache_plan(payload) == plan
    cursor = Mock()
    # No logical conflict, archived successor receipt or node conflict, then locked source.
    cursor.fetchone.side_effect = [None, None, None, dict(task_id="dispatch")]
    checks.lock_compute_submission(cursor, original["node_id"], payload, original)
    if drift in ("missing", "no_checkpoint"):
        path = root / "_meta.json"
        meta = json.loads(path.read_bytes())
        del meta["factors"]["b"]
        checks.write_index(path, meta)
        (root / "single/b.parquet").unlink()
        checks.metric_path(root, "b").unlink()
    elif drift in ("incomplete", "attempt_completed", "incomplete_completed"):
        path = (checks.attempt_path(plan, "287") if drift == "attempt_completed"
                else checks.generation_root(plan) / "incomplete.json")
        change = dict(failed={}) if drift == "incomplete" else dict(completed_factor_names=["c"])
        checks.write_index(path, dict(json.loads(path.read_bytes()), **change))
    else:
        path = root / "checkpoints/287.json"
        receipt = json.loads(path.read_bytes())
        receipt[drift + "_factor_names"] = ["c"] if drift == "requested" else []
        checks.write_index(path, receipt)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    monkeypatch.setattr(checks.shutil, "copytree", Mock(side_effect=AssertionError("unexpected copy")))
    with pytest.raises(checks.BindingConflict, match="cache_coverage_mismatch"):
        asyncio.run(recovery.verify_retry(client, original, prior, dict(payload)))
    assert payload["resume_requested"] == ["b", "c"]
    for check in (checks.cache_plan, checks.staging_conflict):
        with pytest.raises(checks.BindingConflict, match="cache_coverage_mismatch"):
            check(payload)
    # The transaction must derive coverage independently from the locked source config.
    payload.pop("resume_requested")
    cursor = Mock()
    cursor.fetchone.return_value = None
    with pytest.raises(checks.BindingConflict, match="cache_coverage_mismatch"):
        checks.lock_compute_submission(cursor, original["node_id"], payload, original)
    assert cursor.execute.call_count == 3
    assert cursor.execute.call_args_list[0].args[1][0].startswith("factor-batch:")
    assert "logical_binding_digest" in cursor.execute.call_args_list[1].args[0]
    assert "resumed_from_task_id" in cursor.execute.call_args.args[0]
    with pytest.raises(checks.BindingConflict, match="cache_coverage_mismatch"):
        checks.stage_generation(plan, "287", requested=["c"], **(
            {"source_requested": prior["factor_names"]} if drift == "no_checkpoint" else {}))
    assert before == {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}


def test_dispatch_288_rejects_stale_probe_and_projects_only_the_bound_base(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from backend.services.dataset_release import monthly_subprocess
    from backend.services.quantevolver import task_admission as admission, task_runtime_probe as probe
    from backend.services.quantevolver import backtest_base_data_memory_cache as base

    settings = SimpleNamespace(wsl_project_root="/repo", wsl_python="/python", wsl_distro="Ubuntu")
    monkeypatch.setattr(admission, "node_runtime_settings", lambda: settings)
    monkeypatch.setattr(probe.os, "getuid", lambda: 1, raising=False)
    monkeypatch.setattr(scope.guard, "show_unit", lambda *_: dict(ControlGroup="/test"))
    monkeypatch.setattr(scope.guard, "validate_slice", lambda *_: None)
    monkeypatch.setattr(scope.guard, "memory_snapshot", lambda *_: dict(
        training_memory=G, training_swap=0, available=56 * G, swap_free=40 * G,
        memory_full_avg10=0, io_full_avg10=0))
    monkeypatch.setattr(scope, "windows_available", lambda: 56 * G)
    headers = Mock(return_value=dict(projected_current_bytes=20 * G))
    monkeypatch.setattr(base, "projected_load_plan", headers)

    def transport(command, *, input, **kwargs):
        request = json.loads(input)
        response = dict(isolation_verified=True)
        assert probe.isolation_reason(tmp_path, scope.guard.OFFICIAL,
                                      factor=request["factor_base"], result=response) is None
        return SimpleNamespace(stdout=json.dumps(response))

    monkeypatch.setattr(monthly_subprocess, "run_headless", transport)
    request = dict(task_type="official_factor_full_compute", factor_directory="/release/factors", factor_workers=1)
    result = admission.native_observation(admission.LOCAL, request)
    assert result["factor_headroom"]["additional_workers"] == 1
    headers.assert_called_once_with("/release/factors", supplemental_data_dir=None)
    narrow = dict(request, factor_columns=[["a"], ["b"]])
    admission.native_observation(admission.LOCAL, narrow)
    headers.assert_called_with("/release/factors", supplemental_data_dir=None, column_sets=[["a"], ["b"]])
    override = dict(request, factor_worker_mb="32768")
    denied = admission.native_observation(admission.LOCAL, override)
    assert denied["factor_headroom"]["estimated_worker_peak_bytes"] == 32 * G
    assert denied["factor_headroom"]["additional_workers"] == 0
    monkeypatch.setattr(monthly_subprocess, "run_headless", Mock(return_value=SimpleNamespace(
        stdout=json.dumps(result))))
    drift = admission.native_observation(admission.LOCAL, override)
    assert not drift["isolation_verified"] and drift["worker_error"] == "factor_base_memory_unverified"
    monkeypatch.setattr(monthly_subprocess, "run_headless", Mock(return_value=SimpleNamespace(
        stdout='{"isolation_verified":true}')))
    stale = admission.native_observation(admission.LOCAL, request)
    assert not stale["isolation_verified"] and stale["worker_error"] == "factor_base_memory_unverified"


@pytest.mark.parametrize("device", ["cuda", "gpu"])
@pytest.mark.parametrize("location", ["top", "payload"])
@pytest.mark.parametrize("selector", [None, "task_type", "handler_task_type"])
@pytest.mark.parametrize("windows,projected", [(14 * G, 20 * G), (None, 20 * G), (60 * G, 32 * G)])
def test_full_batch_rejects_gpu_before_placement_or_load(
        monkeypatch, tmp_path, capsys, device, location, selector, windows, projected):
    from backend.services.dispatch_service import DispatchService
    from backend.services.quantevolver import official_factor_batch_compute_service as batch
    from backend.services.quantevolver import task_admission

    task = "official_evaluation" if selector else scope.guard.OFFICIAL
    payload = {selector: scope.guard.OFFICIAL} if selector else {}
    data = dict(task_type=task, payload=payload, node_id=task_admission.LOCAL)
    (data if location == "top" else payload)["compute_device"] = device
    service = DispatchService()
    monkeypatch.setattr(service, "get_node", Mock(side_effect=AssertionError("selected a node")))
    monkeypatch.setattr(scope, "windows_available", Mock(return_value=windows))
    monkeypatch.setattr(batch, "projected_load_plan", Mock(return_value=dict(projected_current_bytes=projected)))
    loader = Mock(side_effect=AssertionError("started loading"))
    monkeypatch.setattr(batch.BacktestBaseDataMemoryCache, "load_once", loader)
    reason = "official_factor_full_compute_requires_cpu"
    with pytest.raises(task_admission.AdmissionError, match=reason):
        asyncio.run(service.plan_task(data))
    with pytest.raises(ValueError, match=reason):
        asyncio.run(service._create_custom_task(data, {}))
    worker = task_admission.dispatch_payload(task, data, {})
    runner = run_official_evaluation_wsl if selector else run_official_factor_full_compute_wsl
    path = tmp_path / "worker.json"
    path.write_text(json.dumps(worker))
    monkeypatch.setattr(sys, "argv", [runner.__file__, str(path)])
    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda _: None)
    monkeypatch.setattr(scope, "current_group", Mock(side_effect=AssertionError("entered a lease")))
    assert runner.main() == 1
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert result.get("data", result)["error"] == reason
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda _: None)
    with pytest.raises(ValueError, match=reason):
        batch.OfficialFactorBatchComputeService().compute(worker)
    service.get_node.assert_not_called()
    scope.current_group.assert_not_called()
    batch.projected_load_plan.assert_not_called()
    loader.assert_not_called()


@pytest.mark.parametrize("projected,windows,override,expected", [
    (19 * G, 52 * G - 1, None, False),
    (19 * G, 52 * G, None, True),
    (22_412_748_772, 53 * G, None, False),
    (22_412_748_772, 57_846_387_729, None, True),
    (22_412_748_772, 59_993_871_376, "14336", False),
    (22_412_748_772, 59_993_871_377, "14336", True),
    (22_412_748_772, 60 * G, "32768", False),
    (33_926_344_704, 70 * G, None, False),
    (19 * G, 14 * G, None, False),
    (19 * G, None, None, False),
])
def test_batch_probe_and_preload_enforce_identical_envelope(
        headroom, monkeypatch, tmp_path, projected, windows, override, expected):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch
    from backend.services.quantevolver import task_admission

    job, host = headroom
    monkeypatch.setattr(scope, "_peak", 40 * G)
    (job / "memory.max").write_text(str(40 * G))
    (job / "memory.swap.max").write_text(str(24 * G))
    (job / "memory.current").write_text("0")
    (job.parent / "memory.current").write_text(str(G))
    snapshot = dict(training_memory=G, training_swap=0, available=56 * G)
    host.return_value = snapshot
    monkeypatch.setattr(scope, "windows_available", lambda: windows)
    monkeypatch.delenv(scope.FACTOR_WORKER_ENV, raising=False)
    plan = dict(projected_current_bytes=projected, static_identity=("fixture",))
    if projected == 22_412_748_772:
        plan.update(static_file_bytes=3_277_479_379, static_worker_bytes=5_384_648_192,
                    hdf_file_bytes=6_030_337_007, hdf_table_bytes=5_572_800_546, shared_base_bytes=13_750_621_201)
    launch, _ = task_admission.launch_environment(scope.guard.OFFICIAL, {}, dict(
        custom_env={scope.FACTOR_WORKER_ENV: override}), dict(log_root="/root/log"))
    proof = scope.factor_preflight(plan, snapshot, 1, worker_mb=launch.get(scope.FACTOR_WORKER_ENV))
    assert bool(proof["additional_workers"]) is expected
    shared = plan.get("shared_base_bytes", projected)
    assert proof["estimated_base_bytes"] == shared + 4 * G
    if override:
        monkeypatch.setenv(scope.FACTOR_WORKER_ENV, override)
    assert proof == scope.factor_preflight(plan, snapshot, 1)
    worker = batch.OfficialFactorBatchComputeService()
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR", tmp_path)
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda _: None)
    monkeypatch.setattr(worker, "_assert_official_cache_root", Mock())
    worker._eligibility_service = Mock()
    worker._eligibility_service.list_eligible_factors.return_value = [{"factor_name": "one"}]
    worker._universe_service = Mock()
    worker._universe_service.metadata.return_value = {}
    monkeypatch.setattr(batch, "projected_load_plan", Mock(return_value=plan))
    loader = Mock(side_effect=RuntimeError("stop at load"))
    monkeypatch.setattr(batch.BacktestBaseDataMemoryCache, "load_once", loader)
    with pytest.raises(RuntimeError, match="stop at load" if expected else "insufficient_headroom"):
        worker.compute(dict(task_id="bounds", factor_names=["one"], factor_data_dir="/fixture",
                            start_date="2026-01-01", end_date="2026-01-02", workers=1))
    assert loader.called is expected
    if expected:
        assert loader.call_args.kwargs["project_static"] is True
        assert loader.call_args.kwargs["direct_hdf"] is True
    for key in ("windows_required_bytes", "net_headroom_bytes", "estimated_worker_peak_bytes", "additional_workers"):
        assert scope.last_proof[key] == proof[key]
    if override == "32768":
        with pytest.raises(scope.InsufficientHeadroom):
            worker._select_batch_workers(1, batch.ResourceSnapshot(100, 80, 0, 56000))
        assert scope.last_proof["estimated_worker_peak_bytes"] == proof["first_worker_peak_bytes"] == 32 * G + 8_662_286_336
    # Replay the actual pending allocations against fresh kernel and host samples.
    for resident in (shared, shared // 4096 * 4096):
        for context in (0, 4 * G):
            used = resident + context
            (job / "memory.current").write_text(str(used))
            (job.parent / "memory.current").write_text(str(G + used))
            host.return_value = dict(available=56 * G - used)
            monkeypatch.setattr(scope, "windows_available", lambda n=used: None if windows is None else windows - n)
            try:
                if context:
                    slots = worker._select_batch_workers(1, batch.ResourceSnapshot(100, 80, 0, 56000))
                else:
                    slots = worker._capacity(1, base=scope.CONTEXT_RESERVE,
                                             peak=scope.factor_worker_peak(worker._projected_worker_bytes))
            except scope.InsufficientHeadroom:
                slots = 0
            assert scope.last_proof["estimated_worker_peak_bytes"] == proof["first_worker_peak_bytes"]
            needed = resident + 4 * G + proof["first_worker_peak_bytes"] + G
            assert slots == int(windows is not None and windows >= needed + 16 * G and needed <= 40 * G)
            if expected:
                assert slots == 1


def test_hdf_transient_peak_can_exceed_first_worker_base():
    plan = dict(projected_current_bytes=43 * G, shared_base_bytes=17 * G,
                static_file_bytes=G, static_worker_bytes=G + 1)
    estimates, reserve = scope.factor_estimates(plan)
    assert reserve == 2 * G + scope.MIB
    assert estimates == dict(base=43 * G - 12 * G - reserve, peak=12 * G + reserve)


@pytest.mark.parametrize("bad", ["", "0", "-1", "12.5", "NaN"])
def test_factor_estimate_invalid_at_both_ends(monkeypatch, bad):
    from backend.services.quantevolver import task_admission

    monkeypatch.setenv(scope.FACTOR_WORKER_ENV, bad)
    with pytest.raises(ValueError, match="invalid_official_factor_worker_estimate"):
        scope.factor_worker_peak()
    with pytest.raises(task_admission.AdmissionError, match="invalid_official_factor_worker_estimate"):
        task_admission.launch_environment(scope.guard.OFFICIAL, {}, dict(custom_env={scope.FACTOR_WORKER_ENV: bad}),
                                          dict(log_root="/root/log"))


def test_288_one_cpu_actual_headers_and_floor(monkeypatch):
    snapshot = dict(training_memory=0, training_swap=0, available=56 * G)
    shared = 5_572_800_546 + 2 * G
    plan = dict(shared_base_bytes=shared, projected_current_bytes=shared + 6_030_337_007 + 4 * G,
                static_worker_bytes=1_622_770_688, static_file_bytes=2_077_998_172, full_width=False)
    monkeypatch.delenv(scope.FACTOR_WORKER_ENV, raising=False)
    monkeypatch.setattr(scope, "windows_available", lambda: 44_156_260_352)
    proof = scope.factor_preflight(plan, snapshot, 1)
    assert proof["additional_workers"] == 1
    assert proof["windows_required_bytes"] == shared + (4 + 12 + 1 + 16) * G
    assert proof["windows_after_one_bytes"] >= 16 * G
    assert proof["first_worker_peak_bytes"] == proof["estimated_worker_peak_bytes"] == 12 * G
    assert proof["job"]["max"] == 40 * G
    for available, error in [(20 * G - 1, "windows_physical_memory_below_watermark"),
                             (proof["windows_required_bytes"] - 1, "windows_projected_headroom_insufficient")]:
        monkeypatch.setattr(scope, "windows_available", lambda: available)
        denied = scope.factor_preflight(plan, snapshot, 1)
        assert denied["additional_workers"] == 0 and denied["windows_error"] == error
    monkeypatch.setattr(scope, "windows_available", lambda: 44_156_260_352)
    full = dict(plan, full_width=True, static_file_bytes=3_277_479_379, static_worker_bytes=5_384_648_192)
    blocked = scope.factor_preflight(full, snapshot, 1)
    assert blocked["additional_workers"] == 0
    assert blocked["estimated_worker_peak_bytes"] == 12 * G + 8_662_286_336


def test_retry_plan_uses_only_request_and_rejects_drift(monkeypatch):
    from backend.services.quantevolver import task_admission as admission
    from backend.services.quantevolver.factor_eligibility_service import FactorEligibilityService

    code = "frame = pd.read_parquet(path, columns=['a', 'b'])"
    catalog = Mock(return_value=[dict(id=1, factor_name="pending", code_text=code)])
    monkeypatch.setattr(FactorEligibilityService, "list_eligible_factors", catalog)
    payload = dict(resumed_from_task_id="288", zero_base={"worker": "288"}, factor_names=["pending"],
                   definitions={"1": dict(digest=hashlib.sha256(code.encode()).hexdigest()[:16])})
    assert admission.factor_column_sets(payload) == [["a", "b"]]
    catalog.assert_called_once_with(factor_names=["pending"], include_disabled=False)
    assert admission.factor_column_sets({"factor_names": ["pending"]}) is None
    assert admission.factor_column_sets(dict(payload, definitions={"1": {}})) is None
    assert admission.factor_column_sets({}) is None
    with pytest.raises(admission.AdmissionError, match="definition_mismatch"):
        admission.factor_column_sets(dict(payload, definitions={"1": {"digest": "stale"}}))


@pytest.mark.parametrize("recovers", [True, False])
def test_post_load_requires_new_measurement_before_first_fork(monkeypatch, recovers):
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    worker = batch.OfficialFactorBatchComputeService()
    worker._projected_worker_bytes = 0
    reads = []
    monkeypatch.setattr(batch.time, "sleep", lambda _: None)
    monkeypatch.setattr(scope, "last_proof", dict(windows_error="windows_projected_headroom_insufficient",
                                                 sampled_additional_workers=1))

    def check(count, **kwargs):
        reads.append(kwargs)
        if len(reads) == 2 and recovers:
            return count
        raise scope.InsufficientHeadroom()

    monkeypatch.setattr(worker, "_capacity", check)
    if recovers:
        assert worker._check_loaded_base() == 1 and len(reads) == 2
    else:
        with pytest.raises(scope.InsufficientHeadroom):
            worker._check_loaded_base()
        assert len(reads) == 5
    assert reads == [dict(base=4 * G, peak=12 * G)] * len(reads)


def test_probe_digest_covers_implicit_projection(monkeypatch):
    from backend.services.quantevolver import task_runtime_probe as probe

    task = scope.guard.OFFICIAL
    before = probe.code_digest(task)
    real = probe.digest_files

    def changed(root, paths):
        target = "services/quantevolver/offline_code_text_factor_executor.py"
        assert target in paths
        return real(root, [path for path in paths if path != target])

    monkeypatch.setattr(probe, "digest_files", changed)
    assert probe.code_digest(task) != before
