"""The eight dispatch branches against the deployed status-only Results API. No live I/O."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID, uuid4

import httpx
import pandas as pd
import pytest

from backend.db import pg_pool
from backend.routers import dispatch, factor_correlation, factor_metrics
from backend.services import dispatch_service as service
from backend.services.dataset_release import active_task_binding, monthly_subprocess, monthly_worker_nodes
from backend.services.quantevolver import factor_compute_preflight as checks
from backend.services.quantevolver import factor_zero_base as recovery
from backend.services.quantevolver import official_factor_batch_compute_service as batch
from backend.services.quantevolver import task_admission as admission, task_runtime_probe as probe
from backend.services.quantevolver.monthly_factor_plan import digest
from backend.services.quantevolver.qe_eval_v2_metric_engine import EVAL_WINDOWS
from backend.services.quantevolver.qe_workspace_client import QEWorkspaceClient
from test_g13_g14_remote_first_and_cross_host_identity import cache, catalog, plan

W, R = admission.LOCAL, admission.REMOTE
FULL, CORR, QE = "official_factor_full_compute", "correlation_compute", "qe_evolution"
TYPES = (FULL, CORR, "official_evaluation", "fin_quant", "fin_model", "fin_factor", "fin_factor_report", QE)
RELEASES = {W: "4008ba7732168819613fd0072203562ba98f1fad", R: "e5d75965216d4e322a5be5d3766f33a08f426d01"}
KERNELS = {W: "6.6.87.2-microsoft-standard-WSL2", R: "7.0.0-38-generic"}
PYTHONS = {W: "3.10.19", R: "3.10.20"}


def codes(candidate):
    return {reason["code"] for reason in candidate["blockers"]}


def run(task, **kwargs):
    return asyncio.run(dispatch.preflight_task(dispatch.TaskCreateRequest(task_type=task, task_name="offline", **kwargs)))


@pytest.fixture
def protocol(tmp_path, monkeypatch):
    state = SimpleNamespace(
        health={"status": "ok"}, rows=[dict(id=None, status="running", task_type="rdagent", command="fin_quant")],
        metrics=["None"], native={}, requests=[], probes=[], query=[], cache=tmp_path, loops=[{"ic": 0.0}],
        completed=("qe", "qe_Loop1"), qe_metrics={"Rank IC": 0.0}, unavailable=set(),
        nodes={n: dict(node_id=n, api_base_url="http://" + n, status="online", workspace_base="/data/qe",
                       linux_home="/home/test",
                       capabilities=[*service._TASK_TYPE_COMMANDS, QE]) for n in (W, R)})
    state.settings = SimpleNamespace(wsl_project_root="/project", wsl_python="/env/bin/python", wsl_distro="test")
    monkeypatch.setattr(monthly_worker_nodes.MonthlyNodeRuntimeSettings, "from_env", lambda: state.settings)
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    monkeypatch.setenv("AISTOCK_COMPUTE_NODE_ID", W)
    monkeypatch.setattr(service.DispatchService, "get_node", lambda self, node_id: state.nodes[node_id])
    monkeypatch.setattr(service.DispatchService, "_insert_task", lambda *a: pytest.fail("preflight inserted a task"))
    # Earlier suites may have restored bound methods on the router singleton.
    # A fresh instance keeps both lookup and insert behind the offline guards.
    monkeypatch.setattr(dispatch, "_svc", service.DispatchService())
    monkeypatch.setattr(service, "get_conn", lambda: pytest.fail("unexpected dispatch database access"))
    original = active_task_binding.freeze_active_dataset_task_binding

    def freeze(consumer_id, node_id):
        return original(consumer_id=consumer_id, node_id=node_id, resolver=lambda **scope: dict(
            **scope, schema_version="aistock_active_dataset_consumer_binding_v1", generation="g",
            candidate_root="/snapshot", release_id="release", cutoff="2026-11-30", resolved_once=True,
            legacy_fallback=False, profile_sha256="a" * 64, dataset_manifest_sha256="b" * 64))

    state.freeze = freeze
    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding", freeze)
    monkeypatch.setattr(service, "freeze_optional_active_dataset_task_binding", freeze)
    conn = MagicMock()
    cursor = conn.__enter__.return_value.cursor.return_value.__enter__.return_value

    def query(sql, args):
        assert "WHERE node_id=%s AND status='completed'" in sql and sql.strip().startswith("SELECT")
        state.query.append(args)

    cursor.execute.side_effect = query
    cursor.fetchone.side_effect = lambda: state.completed
    monkeypatch.setattr(pg_pool, "get_conn", lambda: conn)
    monkeypatch.setattr(QEWorkspaceClient, "for_node", lambda n: QEWorkspaceClient(
        base_url="http://" + n + "/api/v1/qe_workspace", node_id=n))

    def get(request):
        assert request.method == "GET"
        n, path = request.url.host, request.url.path
        state.requests.append((n, path))
        if path in state.unavailable:
            return httpx.Response(503)
        manifest = dict(os=dict(release=KERNELS[n]), python=dict(version=PYTHONS[n]))
        digest = sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        paths = dict(ok=True, repo_root="/releases/" + RELEASES[n], workspace_root="/state/workspace",
                     log_root="/state/log")
        data = dict(deployment_snapshot_id="s", dataset_manifest_sha256="b" * 64, cutoff_trade_date="20261130",
                    qlib_calendar_sha256="c"*64, qlib_instruments_sha256="d"*64, st_pit_snapshot_id="s",
                    st_pit_manifest_sha256="e"*64, resolved_node_id=n, resolved_data_root_uri="/snapshot")
        qe_path = "/api/v1/qe_workspace"
        responses = {
            "/health": state.health, "/_debug/paths": paths, "/scheduler/tasks": {"items": state.rows},
            "/system/metrics": dict(running_tasks=state.metrics, ram_used_pct=2.8,
                                    versions=dict(rdagent_commit=RELEASES[n][:7], python_version=PYTHONS[n])),
            qe_path + "/dataset-identity": dict(schema_version="qe_dataset_identity_v1", complete=True, missing=[],
                                               acquisition_suggestions=[], reason_code=None, dataset=data),
            qe_path + "/execution-environment": dict(schema_version="qe_execution_environment_manifest_v1",
                execution_environment_snapshot_id="sid", execution_environment_manifest_sha256=digest, manifest=manifest),
            qe_path + "/config": {"workspace_base": "/data/qe"},
            qe_path + "/tasks/qe/loops/Loop1/metrics": state.qe_metrics,
            "/scheduler/tasks/7": {"task": state.rows[-1]},
            "/tasks/log7/loops": {"loops": state.loops},
        }
        assert path in responses, path
        return httpx.Response(200, content=json.dumps(responses[path]))

    client = httpx.AsyncClient

    def direct(**kw):
        assert kw["trust_env"] is False
        return client(transport=httpx.MockTransport(get), **kw)

    monkeypatch.setattr(httpx, "AsyncClient", direct)

    def native(n, req):
        if req["task_type"] in probe.CUSTOM and n == W:
            req = dict(req, runner_root=state.settings.wsl_project_root, interpreter=state.settings.wsl_python)
        state.probes.append(req)
        task = req["task_type"]
        assert req["paths"]["repo_root"] == "/releases/" + RELEASES[n]
        stat = tmp_path.stat()
        result = dict(cpu_count=24, memory_available_mb=50000, vram_free_mb=6100 if n == R else 14000,
                      gpu_vram_mb=6144 if n == R else 16384, handler_available=True, isolation_verified=n == W,
                      release=RELEASES[n], kernel=KERNELS[n], python=PYTHONS[n], storage_writable=True,
                      release_sha256=probe.WORKER_DIGESTS["custom" if task in probe.CUSTOM else task],
                      code_sha256=probe.code_digest(task), storage_readable=True,
                      cache_path=str(tmp_path), cache_stat=[stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns])
        if req.get("cache_ref") and n == W:
            result["readback_sha256"] = probe.verify_replica(tmp_path, req["cache_ref"])
        if "runner_root" in req:
            result.update(runner_root=req["runner_root"], interpreter=req["interpreter"])
        if task in probe.COMMANDS:
            result["cli_path"] = "/home/test/miniconda3/envs/rdagent-gpu/bin/rdagent"
        return dict(result, **state.native)

    state.transport = admission.native_observation
    monkeypatch.setattr(admission, "native_observation", native)
    return state


@pytest.mark.parametrize("task", TYPES)
def test_actual_dispatch_branches(protocol, task):
    assert set(TYPES) == service._CUSTOM_TASK_TYPES | set(service._TASK_TYPE_COMMANDS) | {QE}
    kwargs = dict(compute_device="cpu") if task in probe.CUSTOM or task == "fin_quant" else {}
    report = run(task, **kwargs)
    both = {c["node_id"]: c for c in report["candidates"]}
    assert set(both) == {W, R}
    for node in both:
        assert both[node]["running_tasks_state"] == "unknown"
        for endpoint in ("/health", "/scheduler/tasks", "/system/metrics", "/_debug/paths",
                         "/api/v1/qe_workspace/execution-environment", "/api/v1/qe_workspace/dataset-identity"):
            assert (node, endpoint) in protocol.requests
    if task in probe.CUSTOM:
        # A legacy worker without controller-pinned native tooling remains ineligible.
        assert "worker_environment_mismatch" in codes(both[R])
        assert not both[R]["admitted"]
        assert not both[R]["publish_readback_ready"]
        if task == CORR:
            assert report["selected_node_id"] is None
            assert "cache_generation_required" in codes(both[W])
            assert both[W]["required_memory_mb"] == 24576
        else:
            assert report["selected_node_id"] == W, both
            assert both[W]["required_memory_mb"] == 45056
    elif task in ("fin_model", QE):
        assert report["selected_node_id"] == W, both
        assert both[R]["required_vram_mb"] == 8192
        assert "gpu_capacity_insufficient" in codes(both[R])
        if task == QE:
            assert protocol.query == [(W,), (R,)]
            assert (W, "/api/v1/qe_workspace/tasks/qe/loops/Loop1/metrics") in protocol.requests
    else:
        assert report["selected_node_id"] == R and both[W]["admitted"], both
        assert both[R]["readback_source"] == "result_directory"


@pytest.mark.parametrize("change,expected", [
    (dict(handler_available=False), "handler_unavailable"), (dict(code_sha256="drift"), "worker_code_mismatch"),
    (dict(storage_readable=False), "publish_readback_unverified"),
    (dict(storage_writable=False), "result_store_unavailable"),
    (dict(release_sha256="stale"), "worker_release_unverified"),
    (dict(cli_path=None), "worker_environment_mismatch"),
    (dict(kernel="other"), "worker_release_unverified"), (dict(python="3.12"), "worker_release_unverified"),
    (dict(memory_available_mb=None), "memory_available_mb_unverified"),
])
def test_node1_fails_closed(protocol, change, expected):
    protocol.native.update(change)
    report = run("fin_quant", node_id=R, compute_device="cpu")
    assert report["selected_node_id"] is None
    assert expected in codes(report["candidates"][0])


@pytest.mark.parametrize("task", TYPES)
@pytest.mark.parametrize("fault", ["status", "/scheduler/tasks", "/system/metrics", "/_debug/paths",
                                    "release", "revoked"])
def test_health_alone_never_sufficient(protocol, task, fault):
    protocol.health["handlers"] = [probe.CUSTOM.get(task, task)]
    kwargs = dict(node_id=W, compute_device="cpu")
    if task == CORR:
        _, options = cache(catalog(3))
        kwargs.update(binding_digest=options["source_binding_digest"], cache_generation=options["cache_generation"])
    if fault == "status":
        protocol.health.pop("status")
    elif fault == "release":
        protocol.native.update(release_sha256=None)
    elif fault == "revoked":
        protocol.health["handlers"] = {probe.CUSTOM.get(task, task): False}
    else:
        protocol.unavailable.add(fault)
    result = run(task, **kwargs)
    assert result["selected_node_id"] is None
    candidate, = result["candidates"]
    assert not candidate["executable_verified"]
    if fault == "status" or fault.startswith("/"):
        assert not protocol.probes
    else:
        assert protocol.probes and "handler_unavailable" in codes(candidate)


@pytest.mark.parametrize("task,key,value", [
    ("fin_quant", "PATH", ""), ("fin_quant", "RDAGENT_STATE_ROOT", "/another-state"),
    ("fin_model", "PYTHONPATH", "/other-release"), (FULL, "AISTOCK_REPO_ROOT", "/missing"),
    (FULL, "AISTOCK_SCHEDULER_PYTHON", "/other/bin/python"), (FULL, "RDAGENT_STATE_ROOT", "/bad"),
    ("official_evaluation", "PYTHONHOME", "/other"), (CORR, "AISTOCK_REPO_ROOT", "/bad"),
])
def test_launch_conflict_precedes_insert(protocol, task, key, value):
    kwargs = dict(node_id=W, custom_env={key: value, "API_TOKEN": "private-example"})
    result = run(task, **kwargs)
    assert result["selected_node_id"] is None and "worker_environment_mismatch" in codes(result["candidates"][0])
    with pytest.raises(admission.AdmissionError, match="no_verified_execution_node"):
        asyncio.run(dispatch._svc.create_and_submit_task(dict(task_type=task, task_name="offline", **kwargs)))
    assert "private-example" not in str(protocol.probes) + str(result)


@pytest.mark.parametrize("task", [FULL, "fin_quant"])
def test_launch_defaults_are_the_submitted_identity(protocol, monkeypatch, task):
    insert = Mock(side_effect=RuntimeError("isolated insert"))
    monkeypatch.setattr(dispatch._svc, "_insert_task", insert)
    request = dict(task_type=task, task_name="offline", node_id=W, custom_env={"API_TOKEN": "private-example"})
    with pytest.raises(RuntimeError, match="isolated insert"):
        asyncio.run(dispatch._svc.create_and_submit_task(request))
    env = insert.call_args.args[0]["env_overrides"]
    observed, = protocol.probes
    assert "private-example" not in str(observed) and "API_TOKEN" not in str(observed)
    assert env["RDAGENT_STATE_ROOT"] == "/state"
    if task == FULL:
        assert observed["runner_root"] == env["AISTOCK_REPO_ROOT"] == "/project"
        assert observed["interpreter"] == env["AISTOCK_SCHEDULER_PYTHON"] == "/env/bin/python"
    else:
        assert observed["search_path"] == env["PATH"] == service._default_rdagent_conda_path("/home/test")


def test_empty_path_directory_cannot_use_sibling_cli(protocol, monkeypatch):
    native = admission.native_observation
    which = Mock(return_value=None)
    monkeypatch.setattr(probe.shutil, "which", which)

    def resolve(node, req):
        return dict(native(node, req), handler_available=bool(probe.resolve_cli(req["search_path"])))

    monkeypatch.setattr(admission, "native_observation", resolve)
    env = {"PATH": "/empty-dir", "PRIVATE_PASSWORD": "not-for-probe"}
    assert run("fin_quant", node_id=R, custom_env=env)["selected_node_id"] is None
    which.assert_called_once_with("rdagent", path="/empty-dir")
    assert "not-for-probe" not in str(protocol.probes)


@pytest.fixture
def mounted_wsl(protocol, storage, monkeypatch):
    node = protocol.nodes[W]
    node.pop("linux_home")
    node.update(qlib_rdagent_root="/mnt/f/Dev/RD-Agent-main", workspace_base="/mnt/f/Dev/RD-Agent-main/workspace",
                qlib_data_path="/mnt/wsl/data/day", qlib_minute_path="/mnt/wsl/data/minute",
                factor_data_dir="/mnt/wsl/data/factors")
    protocol.bin = "/home/worker-a/miniconda3/envs/rdagent-gpu/bin"
    protocol.settings.wsl_python = protocol.bin + "/python"
    native = admission.native_observation

    def execute(command, *, input, **kwargs):
        assert command[command.index("--") + 1] == protocol.settings.wsl_python
        request = json.loads(input)
        result = native(W, request)
        # Map only the configured interpreter's bin directory to the fixture CLI.
        # Exercise the real shebang, entry point and executable checks.
        search = request["search_path"].split(":")
        cli = probe.resolve_cli(storage[1]["search_path"]) if protocol.bin in search else None
        result.update(handler_available=bool(cli), cli_path=protocol.bin + "/rdagent" if cli else None)
        return SimpleNamespace(stdout=json.dumps(result).encode())

    monkeypatch.setattr(monthly_subprocess, "run_headless", execute)
    monkeypatch.setattr(admission, "native_observation", protocol.transport)
    return protocol


@pytest.mark.parametrize("task", probe.COMMANDS)
@pytest.mark.parametrize("explicit", [False, True])
def test_mounted_wsl_launch_identity(mounted_wsl, monkeypatch, task, explicit):
    state = mounted_wsl
    env = {"API_TOKEN": "private-example"}
    if explicit:
        env["PATH"] = "/opt/other:" + state.bin + ":/usr/bin"
    kwargs = dict(node_id=W, custom_env=env)
    preview = run(task, **kwargs)
    assert preview["selected_node_id"] == W and preview["candidates"][0]["readback_source"] == "result_directory"
    insert = Mock(side_effect=RuntimeError("isolated insert"))
    monkeypatch.setattr(dispatch._svc, "_insert_task", insert)
    with pytest.raises(RuntimeError, match="isolated insert"):
        asyncio.run(dispatch._svc.create_and_submit_task(dict(task_type=task, task_name="offline", **kwargs)))
    submitted = insert.call_args.args[0]["env_overrides"]
    first, second = state.probes
    assert first == second and "private-example" not in str(first)
    assert first["search_path"] == submitted["PATH"]
    if explicit:
        assert submitted["PATH"] == env["PATH"]
    else:
        assert submitted["PATH"].split(":")[0] == state.bin
    assert submitted["QLIB_WSL_CONDA_SH"] == "/home/worker-a/miniconda3/etc/profile.d/conda.sh"
    assert first["paths"]["log_root"] == submitted["RDAGENT_STATE_ROOT"] + "/log"


def test_explicit_search_does_not_require_a_conda_home(mounted_wsl, monkeypatch):
    mounted_wsl.bin = "/opt/worker/bin"
    mounted_wsl.settings.wsl_python = mounted_wsl.bin + "/python"
    kwargs = dict(node_id=W, custom_env={"PATH": mounted_wsl.bin})
    assert run("fin_quant", **kwargs)["selected_node_id"] == W
    insert = Mock(side_effect=RuntimeError("isolated insert"))
    monkeypatch.setattr(dispatch._svc, "_insert_task", insert)
    with pytest.raises(RuntimeError, match="isolated insert"):
        asyncio.run(dispatch._svc.create_and_submit_task(dict(task_type="fin_quant", task_name="offline", **kwargs)))
    env = insert.call_args.args[0]["env_overrides"]
    assert env["PATH"] == mounted_wsl.bin and "QLIB_WSL_CONDA_SH" not in env


@pytest.mark.parametrize("env", [{"PATH": ""}, {"PATH": "/empty"}, {"RDAGENT_STATE_ROOT": "/stale"}])
def test_mounted_wsl_invalid_launch_before_insert(mounted_wsl, env):
    kwargs = dict(node_id=W, custom_env=env)
    result = run("fin_quant", **kwargs)
    assert result["selected_node_id"] is None
    assert codes(result["candidates"][0]) & {"worker_environment_mismatch", "handler_unavailable"}
    with pytest.raises(admission.AdmissionError, match="no_verified_execution_node"):
        asyncio.run(dispatch._svc.create_and_submit_task(dict(task_type="fin_quant", task_name="offline", **kwargs)))


@pytest.mark.parametrize("task", probe.CUSTOM)
@pytest.mark.parametrize("key", ["AISTOCK_CUSTOM_SCOPE", " AISTOCK_CUSTOM_SCOPE_ID ", "XDG_RUNTIME_DIR",
                                 "DBUS_SESSION_BUS_ADDRESS"])
def test_custom_scope_rejected_before_insert(protocol, task, key):
    kwargs = dict(node_id=W, custom_env={key: "stale"})
    if task == CORR:
        _, options = cache(catalog(3))
        kwargs.update(binding_digest=options["source_binding_digest"], cache_generation=options["cache_generation"])
    result = run(task, **kwargs)
    assert result["selected_node_id"] is None and "worker_environment_mismatch" in codes(result["candidates"][0])
    request = dict(task_type=task, task_name="offline", **kwargs)
    with pytest.raises(admission.AdmissionError, match="no_verified_execution_node"):
        asyncio.run(dispatch._svc.create_and_submit_task(request))
    with pytest.raises(admission.AdmissionError, match="worker_environment_mismatch"):
        asyncio.run(dispatch._svc._create_custom_task(request, protocol.nodes[W]))
    assert not protocol.probes


@pytest.mark.parametrize("typed", [False, True])
@pytest.mark.parametrize("metric", [None, True, False, float("nan"), float("inf"), -float("inf"), {}, "NaN", "0"])
def test_corrupt_metric_is_not_success_or_first_run(protocol, typed, metric):
    protocol.rows.append(dict(id=7, status="success", command="fin_quant", source="scheduler",
                              task_type="fin_quant" if typed else "rdagent", rdagent_log_dir="log7"))
    protocol.loops = [dict(ic=metric)]
    result = run("fin_quant", node_id=R)
    candidate, = result["candidates"]
    assert not result["selected_node_id"] and candidate["readback_source"] == "scheduler_success"
    assert {"publish_readback_unverified", "downstream_consumer_unavailable"} <= codes(candidate)


@pytest.mark.parametrize("loop", [dict(ic=0.0), dict(ic=-1), dict(feedback=True, ic={}), dict(is_sota=True)])
def test_independent_loop_success_evidence(protocol, loop):
    protocol.rows.append(dict(id=7, status="success", command="fin_factor", task_type="rdagent",
                              source="scheduler", rdagent_log_dir="log7"))
    protocol.loops = [loop]
    assert run("fin_factor", node_id=R)["selected_node_id"] == R


def test_no_fallback_from_revocation_or_broken_prior(protocol):
    protocol.health["handlers"] = []
    assert not run(FULL)["selected_node_id"]
    protocol.health.pop("handlers")
    protocol.rows.append(dict(id=7, status="success", command="fin_quant", task_type="rdagent",
                              source="scheduler", rdagent_log_dir="log7"))
    result = run("fin_quant", node_id=R)
    assert result["selected_node_id"] == R
    assert result["candidates"][0]["readback_source"] == "scheduler_success"
    protocol.loops = []
    assert run("fin_quant", node_id=R)["selected_node_id"] is None
    assert run("fin_factor", node_id=R)["selected_node_id"] == R
    protocol.rows[-1]["source"] = "manual"
    assert run("fin_quant", node_id=R)["candidates"][0]["readback_source"] == "result_directory"


@pytest.mark.parametrize("running,expected", [(["None"], "unknown"), ([None, "null", "NaN"], "unknown"),
                                            (["None", 287], "busy"), ([], "none_reported"), (None, "unknown")])
def test_unknown_is_not_idle(running, expected):
    metrics = dict(running_tasks=running)
    assert service.running_tasks_state(metrics) == expected
    assert service._normalize_running_task_ids(metrics) == (["287"] if expected == "busy" else [])


def test_unknown_cannot_clear_known_busy_node(protocol, monkeypatch):
    protocol.nodes[W].update(status="busy", current_task_id="held")
    update = Mock()
    monkeypatch.setattr(dispatch._svc, "update_node_status", update)
    response = asyncio.run(dispatch._svc.probe_node(W))
    assert response["status"] == "busy"
    assert response["metrics"]["running_tasks_state"] == "unknown"
    assert response["metrics"]["running_tasks"] is None
    assert update.call_args.args[:2] == (W, "busy")


def test_correlation_cannot_consume_unpublished_attempt(protocol):
    rows = catalog(3)
    _, options = cache(rows, failed=True)
    source = dict(source_binding_digest=options["source_binding_digest"],
                  cache_generation=options["cache_generation"], source_attempt_id=options["source_attempt_id"])
    result = run(CORR, node_id=W, payload=dict(source_cache=source))
    assert not result["selected_node_id"]
    assert "correlation_requires_publication" in codes(result["candidates"][0])


def test_qe_requires_completed_loop_and_wsl_lease(protocol):
    protocol.completed = None
    assert not run(QE)["selected_node_id"]
    protocol.completed = ("qe", "qe_Loop1")
    protocol.qe_metrics = {"IC": "NaN"}
    assert not run(QE)["selected_node_id"]
    protocol.qe_metrics = {"metrics": {"IC": 0.0}}
    protocol.native.update(isolation_verified=False)
    assert "isolation_capacity_unverified" in codes(run(QE, node_id=W)["candidates"][0])
    assert run(QE, node_id=R, compute_device="cpu")["selected_node_id"] == R


def test_resource_blockers_survive_protocol_repair(protocol):
    protocol.native.update(memory_available_mb=42260, isolation_verified=False, worker_error="official_slice_headroom")
    result = run(FULL, node_id=W)
    assert result["selected_node_id"] is None
    candidate, = result["candidates"]
    assert {"memory_insufficient", "official_slice_headroom"} == codes(candidate)
    assert dict(layer="executable_verified", code="memory_insufficient", available=42260,
                required=45056) in candidate["blockers"]
    assert candidate["publish_readback_ready"]


def test_01_publication_and_02_consume_same_files(protocol, monkeypatch):
    rows = catalog(606)
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **kw: rows)
    monkeypatch.setattr(checks, "active_compute", lambda *a: None)
    for api in (factor_metrics, factor_correlation):
        monkeypatch.setattr(api, "_rows", lambda *a: rows[:20])
        monkeypatch.setattr(api, "_one", lambda *a: {"total": len(rows)})
        monkeypatch.setattr(api, "current_plan", lambda opts: dict(
            plan(W), dataset_binding=protocol.freeze("factor_research", W)))
    first = factor_metrics.plan_metrics(factor_metrics.FactorMetricsPlanRequest(node_id=W))
    assert first["task_admission"]["selected_node_id"] == W
    req = factor_correlation.FactorCorrelationPlanRequest(node_id=W)
    second = factor_correlation.validate_inputs(req)
    assert not second["ok"] and "same_version_cache_pending" in second["blockers"]
    preview = second["plan"]["cache_preflight"]
    assert (preview["cached_factor_count"], preview["eligible_factor_count"]) == (0, 606)
    rows[:] = catalog(3)
    root, options = cache(rows)
    version = options["cache_generation"]
    request = dict(node_id=W, binding_digest=options["source_binding_digest"], cache_generation=version)
    assert run(CORR, **request)["selected_node_id"] == W
    assert run(CORR, **dict(request, cache_generation=uuid4().hex))["selected_node_id"] is None
    (root / "single/factor_1.parquet").write_bytes(b"invalid")
    assert not run(CORR, **request)["selected_node_id"]


def test_287_pinned_preflight_no_claim_no_submit(protocol, monkeypatch):
    binding = protocol.freeze("factor_research", W)
    frozen = dict(plan(W), dataset_binding=binding)
    prior = dict(monthly_binding=frozen, task_id=recovery.LEGACY_RETRY["worker"], factor_names=["a"],
                 definitions={"a": {}}, binding_digest=frozen["binding_digest"])
    retry = recovery.LEGACY_RETRY["dispatch"]
    original = dict(task_id=retry, node_id=W, remote_task_id="287", status="failed", task_type=FULL,
                    config=dict(dataset_binding=binding, payload=prior))
    monkeypatch.setattr(dispatch._svc, "get_task", lambda key: original if key == retry else None)
    verify = AsyncMock(return_value={})
    monkeypatch.setattr(recovery, "verify_retry", verify)
    monkeypatch.setattr(recovery, "claim", lambda *a: pytest.fail("claim in preview"))
    conflict = Mock(return_value=None)
    monkeypatch.setattr(checks, "active_compute", conflict)
    payload = dict(prior, resumed_from_task_id=retry, task_id="next")
    before = deepcopy(payload)
    result = run(FULL, payload=payload)
    assert result["legacy_monthly"] and result["pinned"] and result["selected_node_id"] == W
    assert len(result["candidates"]) == 1 and result["candidates"][0]["admitted"]
    verify.assert_awaited_once()
    protocol.health = dict(handlers=["official_evaluation"])
    assert run(FULL, payload=payload)["selected_node_id"] is None
    protocol.health["status"] = "ok"
    for path in ("/scheduler/tasks", "/system/metrics", "/_debug/paths"):
        protocol.unavailable.add(path)
        assert run(FULL, payload=payload)["selected_node_id"] is None
        protocol.unavailable.clear()
    protocol.native.update(release_sha256="bad")
    assert run(FULL, payload=payload)["selected_node_id"] is None
    protocol.native.clear()
    protocol.health["handlers"] = []
    assert run(FULL, payload=payload)["selected_node_id"] is None
    protocol.health.pop("handlers")
    protocol.native.update(storage_writable=False)
    assert run(FULL, payload=payload)["selected_node_id"] is None
    protocol.native.clear()
    assert run(FULL, payload=payload, custom_env={"RDAGENT_STATE_ROOT": "/bad"})["selected_node_id"] is None
    protocol.native.update(memory_available_mb=42260)
    result = run(FULL, payload=payload)
    assert result["selected_node_id"] is None and "memory_insufficient" in codes(result["candidates"][0])
    protocol.native.update(memory_available_mb=60000, handler_available=False)
    assert run(FULL, payload=payload)["selected_node_id"] is None
    protocol.native.update(handler_available=True)
    conflict.return_value = {"status": "busy"}
    assert "legacy_retry_conflict" in codes(run(FULL, payload=payload)["candidates"][0])
    verify.reset_mock()
    conflict.reset_mock()
    stale = dict(payload=payload, custom_env={"AISTOCK_CUSTOM_SCOPE": "stale"})
    rejected = run(FULL, **stale)
    assert rejected["legacy_monthly"] and rejected["pinned"] and rejected["selected_node_id"] is None
    assert {"worker_environment_mismatch", "legacy_retry_conflict"} <= codes(rejected["candidates"][0])
    verify.assert_awaited_once()
    conflict.assert_called_once()
    conflict.return_value = None
    with pytest.raises(admission.AdmissionError, match="no_verified_execution_node"):
        asyncio.run(dispatch._svc.create_and_submit_task(dict(task_type=FULL, task_name="offline", **stale)))
    verify.side_effect = ValueError("missing native receipt")
    assert run(FULL, payload=payload)["selected_node_id"] is None
    assert payload == before and not list(protocol.cache.iterdir())


def test_legacy_worker_seals_new_catalog_without_rewriting_attempt(protocol, monkeypatch):
    """Old 01 has no logical digest. The 02 reader still requires full code and value hashes."""
    rows = catalog(606)
    frozen = plan(W)
    monkeypatch.setattr(checks, "current_plan", lambda _: frozen)
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **kw: rows)
    monkeypatch.setattr(checks, "active_compute", lambda *a: None)
    root, previous = checks.stage_generation(frozen)
    version = root.parent.name
    batch_id = str(UUID(version))
    entries, metrics = {}, []
    for row in rows:
        name = row["factor_name"]
        pd.DataFrame({"value": [1., 2.]}).to_parquet(root / "single" / f"{name}.parquet")
        entries[name] = dict(factor_id=str(row["id"]), code_hash=row["code_text_hash"], status="ok",
                             binding_digest=frozen["binding_digest"], calc_batch_id=batch_id,
                             window_train_start=frozen["start_date"], window_backtest_end=frozen["backtest_end"],
                             moneyflow_unit_contract_version=checks.MONEYFLOW_UNIT_CONTRACT_VERSION)
        metrics.extend(dict(factor_name=name, eval_window=w) for w in EVAL_WINDOWS)
    names = list(entries)
    checks.write_index(root / "_meta.json", {"factors": entries, "snapshot_status": "pending"})
    with pytest.raises(ValueError, match="legacy_publication_roster_mismatch"):
        checks.stage_metrics(frozen, root, names, metrics, batch_id, "third", legacy_rows=rows[:-1])
    assert checks.stage_metrics(frozen, root, names, metrics, batch_id, "third", legacy_rows=rows) == (3030, [])
    worker = batch.OfficialFactorBatchComputeService()
    worker._monthly, worker._generation_dir = frozen, root
    outcome = worker._promote_snapshot_if_ready(
        overall_success=True, cfg=SimpleNamespace(task_id="third", factor_data_dir=frozen["factor_data_dir"]),
        eligible_names=names, start_date=frozen["start_date"], end_date=frozen["backtest_end"],
        universe_meta={}, base_cache_manifest={}, qlib_bin_path=None)
    assert outcome["status"] == "promoted"
    marker = checks.attempt_path(frozen, "third")
    attempt = json.loads(marker.read_bytes())
    assert "logical_binding_digest" not in attempt
    attempt.update(publish_only=sorted(names), publication_meta_sha256=digest(worker._load_meta()))
    checks.write_index(marker, attempt)
    checks.publish_generation(frozen, root, previous)
    expected = checks.metric_publication_expectation(dict(monthly_binding=frozen, task_id="third", factor_names=names))
    checks.verify_terminal_publication(expected, dict(success=True, binding_digest=frozen["binding_digest"],
        worker_task_id="third", execution_binding_digest=frozen["binding_digest"], calc_batch_id=batch_id,
        published_generation=version, cache_generation=version))
    consumer = checks.batch_inputs(dict(node_id=W, cache_generation=version), correlation=True)
    assert sorted(consumer["factor_names"]) == sorted(names) and consumer["cache_generation"] == version
    assert consumer["logical_binding_digest"] == worker._load_meta()["logical_binding_digest"]
    assert run(CORR, node_id=W, binding_digest=frozen["binding_digest"], cache_generation=version)["selected_node_id"] == W
    rows[0].update(code_text="different", code_text_hash=sha256(b"different").hexdigest()[:16])
    with pytest.raises(ValueError, match="factor_definition_mismatch"):
        checks.batch_inputs(dict(node_id=W, cache_generation=version), correlation=True)


def test_wsl_probe_pins_the_trusted_interpreter_and_root(monkeypatch):
    settings = SimpleNamespace(wsl_project_root="/project", wsl_python="/env/bin/python", wsl_distro="fixture")
    monkeypatch.setattr(monthly_worker_nodes.MonthlyNodeRuntimeSettings, "from_env", lambda: settings)
    execute = Mock(return_value=SimpleNamespace(stdout=b'{"handler_available":false}'))
    monkeypatch.setattr(monthly_subprocess, "run_headless", execute)
    admission.native_observation(W, dict(task_type=FULL))
    command, = execute.call_args.args
    request = json.loads(execute.call_args.kwargs["input"])
    assert command[0] == "wsl.exe" and execute.call_args.kwargs.get("env") is None
    assert request["runner_root"] == command[command.index("--cd")+1] == "/project"
    assert request["interpreter"] == command[command.index("--")+1] == "/env/bin/python"


@pytest.mark.parametrize("windows", [True, False])
def test_ssh_remote_uses_managed_target_and_native_interpreter(monkeypatch, tmp_path, windows):
    settings = SimpleNamespace(node1_python="/opt/python", node1_host="operator@node1", node1_project_root="/legacy")
    monkeypatch.setattr(monthly_worker_nodes.MonthlyNodeRuntimeSettings, "from_env", lambda: settings)
    monkeypatch.setattr(sys, "platform", "win32" if windows else "linux")
    for name in ("SYSTEMROOT", "PROGRAMDATA", "USERPROFILE", "HOME", "SSH_AUTH_SOCK"):
        monkeypatch.setenv(name, str(tmp_path / name))
    monkeypatch.setenv("UNRELATED_SETTING", "not-for-child")
    monkeypatch.setenv("SSH_ASKPASS", "not-for-child")
    execute = Mock(return_value=SimpleNamespace(stdout=b'{"cpu_count":24}'))
    monkeypatch.setattr(monthly_subprocess, "run_headless", execute)
    request = dict(task_type="fin_factor_report", paths={"repo_root": "/releases/worker's path"})
    assert admission.native_observation(R, request)["cpu_count"] == 24
    command, = execute.call_args.args
    options = execute.call_args.kwargs
    assert command[0] == (str(tmp_path / "SYSTEMROOT/System32/OpenSSH/ssh.exe") if windows else "ssh")
    assert command[command.index("-F") + 1] == ("NUL" if windows else "/dev/null")
    assert command[-2] == settings.node1_host and "/legacy" not in command[-1]
    assert {"-T", "BatchMode=yes", "ConnectTimeout=5", "StrictHostKeyChecking=yes", "UpdateHostKeys=no"} <= set(command)
    assert options["check"] and options["capture_output"] and options["timeout"] == 12
    assert not options.get("shell")
    expected = {"HOME", "SSH_AUTH_SOCK"}
    if windows:
        expected.update(("SYSTEMROOT", "PROGRAMDATA", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "WINDIR"))
    assert options["env"] == {k: os.environ[k] for k in expected if os.environ.get(k)}
    parts = shlex.split(command[-1])
    assert parts[:5] == ["exec", "/opt/python", "-I", "-B", "-"] and json.loads(parts[5]) == request
    assert options["input"] == Path(probe.__file__).read_bytes()


@pytest.fixture
def windows_ssh(protocol, monkeypatch, tmp_path):
    protocol.settings.node1_python, protocol.settings.node1_host = "/opt/python", "node1"
    monkeypatch.setattr(admission, "native_observation", protocol.transport)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setenv("SYSTEMROOT", str(tmp_path))
    monkeypatch.setenv("PROGRAMDATA", str(tmp_path))
    execute = Mock()
    monkeypatch.setattr(monthly_subprocess, "run_headless", execute)
    return execute


@pytest.mark.parametrize("missing", ["PROGRAMDATA", "SYSTEMROOT"])
def test_ssh_windows_incomplete_environment_fails_before_spawn(windows_ssh, monkeypatch, missing):
    monkeypatch.delenv(missing)
    candidate, = run("fin_quant", node_id=R)["candidates"]
    assert not candidate["admitted"] and "ssh_environment_missing" in codes(candidate)
    windows_ssh.assert_not_called()


@pytest.mark.parametrize("error,code", [
    (FileNotFoundError(), "ssh_client_missing"),
    (subprocess.TimeoutExpired("ssh", 12), "worker_probe_timeout"),
    (subprocess.CalledProcessError(127, ["ssh"]), "interpreter_missing"),
])
def test_ssh_client_errors_do_not_retry_or_admit(windows_ssh, error, code):
    windows_ssh.side_effect = error
    candidate, = run("fin_quant", node_id=R)["candidates"]
    assert not candidate["admitted"] and code in codes(candidate)
    windows_ssh.assert_called_once()


@pytest.mark.parametrize("task", ["fin_quant", "fin_factor_report"])
def test_ssh_native_replay_requires_worker_proof(protocol, monkeypatch, task):
    replay = admission.native_observation
    protocol.settings.node1_python, protocol.settings.node1_host = "/opt/python", "node1"
    monkeypatch.setattr(admission, "native_observation", protocol.transport)

    def execute(command, **options):
        assert command[-2] == "node1" and options["input"] == Path(probe.__file__).read_bytes()
        req = json.loads(shlex.split(command[-1])[-1])
        assert req["task_type"] == task and req["scheduler_port"] == 80
        return SimpleNamespace(stdout=json.dumps(replay(R, req)).encode())

    monkeypatch.setattr(monthly_subprocess, "run_headless", execute)
    candidate, = run(task, node_id=R, compute_device="cpu")["candidates"]
    assert candidate["admitted"] and candidate["readback_source"] == "result_directory"
    protocol.native.update(code_sha256="drift", storage_writable=False)
    candidate, = run(task, node_id=R, compute_device="cpu")["candidates"]
    assert not candidate["admitted"] and {"worker_code_mismatch", "result_store_unavailable"} <= codes(candidate)


@pytest.mark.parametrize("message,reason", [
    (b"Bad owner or permissions on config", "ssh_config_invalid"),
    (b"Can't open user config file", "ssh_config_invalid"),
    (b"Could not resolve hostname", "ssh_name_resolution_failed"),
    (b"connect to host: Connection refused", "ssh_network_unreachable"),
    (b"Connection timed out", "ssh_network_unreachable"),
    (b"Host key verification failed.", "ssh_host_key_failed"),
    (b"Permission denied (publickey).", "ssh_authentication_failed"),
    (b"Too many authentication failures\nConnection closed", "ssh_authentication_failed"),
    (b"\xff", "ssh_unknown"),
    (b"", "ssh_unknown"),
])
def test_ssh_error_bounded_and_no_secret_echo(windows_ssh, message, reason):
    windows_ssh.side_effect = subprocess.CalledProcessError(
        255, ["ssh"], stderr=message + b" private diagnostic" if message else b"")
    candidate, = run("fin_factor", node_id=R)["candidates"]
    assert not candidate["admitted"] and "ssh_transport_failed" in codes(candidate)
    blocker, = [item for item in candidate["blockers"] if item["code"] == "ssh_transport_failed"]
    assert blocker["reason"] == reason and not candidate["executable_verified"]
    assert "private diagnostic" not in str(candidate)
    windows_ssh.assert_called_once()


@pytest.fixture
def storage(tmp_path, monkeypatch):
    state = tmp_path / "state"
    for name in ("workspace", "log", "scheduler/data", "scheduler/logs"):
        (state / name).mkdir(parents=True)
    python = tmp_path / "python"
    python.touch()
    python.chmod(0o755)
    cli = tmp_path / "rdagent"
    cli.write_bytes(b"#!" + os.fsencode(python) + b"\nfrom rdagent.app.cli import app\n")
    cli.chmod(0o755)
    monkeypatch.setattr(sys, "executable", str(python))
    if os.name == "nt":  # Windows which() applies PATHEXT even to a POSIX launcher.
        monkeypatch.setattr(probe.shutil, "which", lambda name, path: str(Path(path) / name))
    monkeypatch.setattr(probe, "release_digest", lambda repo, task: "release")
    monkeypatch.setattr(probe, "scheduler_user_matches", lambda port: port == 9234)
    paths = dict(repo_root=str(tmp_path), workspace_root=str(state / "workspace"), log_root=str(state / "log"))
    return state, dict(task_type="fin_model", paths=paths, search_path=str(tmp_path), scheduler_port=9234)


def test_native_cold_storage_is_real_and_read_only(storage, tmp_path):
    state, request = storage
    result = {}
    probe.observe_release(request, result)
    assert result["handler_available"] and result["storage_writable"] and result["storage_readable"]
    assert not list((state / "log").iterdir()) and not list((state / "scheduler/data").iterdir())
    probe.observe_release(dict(request, search_path=str(state)), result)
    assert not result["handler_available"]
    probe.observe_release(dict(request, scheduler_port=9235), result)
    assert not result["storage_writable"] and result["worker_error"] == "scheduler_user_unverified"
    (tmp_path / "rdagent").write_bytes(b"#!/other/python\nfrom rdagent.app.cli import app\n")
    request["paths"]["log_root"] = str(tmp_path / "missing")
    probe.observe_release(request, result)
    assert not result["handler_available"]
    assert not result["storage_writable"] and not result["storage_readable"]


def test_scheduler_account_is_bound_to_exact_listener(monkeypatch):
    from io import StringIO

    monkeypatch.setattr(os, "getuid", lambda: 1001, raising=False)
    monkeypatch.setattr(os, "geteuid", lambda: 1001, raising=False)
    data = {"/proc/net/tcp": "0: 00000000:2328 0 0A 0 0 0 1001\n1: 00000000:2329 0 0A 0 0 0 1002\n",
            "/proc/net/tcp6": ""}
    monkeypatch.setattr(probe, "open", lambda path, **kw: StringIO(data[path]), raising=False)
    assert probe.scheduler_user_matches(9000)
    assert not probe.scheduler_user_matches(9001)
    assert not probe.scheduler_user_matches(9002)
    data["/proc/net/tcp6"] = "0: 00000000:2328 0 0A 0 0 0 1002\n"
    assert not probe.scheduler_user_matches(9000)


@pytest.mark.parametrize("task", list(probe.CUSTOM))
def test_runner_and_cache_cannot_mask_scheduler_failure(storage, tmp_path, monkeypatch, task):
    from backend.services.quantevolver import wsl_runtime_guard

    state, request = storage
    request.update(task_type=task, runner_root=str(tmp_path), interpreter=sys.executable, compute_device="cpu")
    handler = tmp_path / "backend/scripts" / f"run_{probe.CUSTOM[task]}_wsl.py"
    handler.parent.mkdir(parents=True)
    handler.touch()
    (tmp_path / "rdagent_assets/factor_values").mkdir(parents=True)
    mem = tmp_path / "meminfo"
    mem.write_text("MemAvailable: 60000000 kB\nMemTotal: 64000000 kB")
    monkeypatch.setattr(probe, "ROOT", tmp_path)
    monkeypatch.setattr(probe, "Path", lambda name: mem if name == "/proc/meminfo" else Path(name))
    monkeypatch.setattr(os, "sched_getaffinity", lambda _: range(24), raising=False)
    monkeypatch.setattr(os, "getuid", lambda: 1001, raising=False)
    monkeypatch.setattr(probe.shutil, "which", lambda *args, **kw: "/usr/bin/systemd-run")
    monkeypatch.setattr(probe, "isolation_reason", lambda *args: None)
    monkeypatch.setattr(probe, "code_digest", lambda _: "matched")
    monkeypatch.setattr(wsl_runtime_guard, "is_wsl_runtime", lambda: True)
    proof = probe.observe(request)
    assert proof["storage_writable"] and proof["handler_available"] and proof["isolation_verified"]
    for drift in (dict(interpreter="/wrong/python"), dict(runner_root="/missing")):
        assert not probe.observe(dict(request, **drift))["handler_available"]
    for name in ("tasks.jsonl", "results.jsonl"):
        ledger = state / "scheduler/data" / name
        ledger.touch()
        ledger.chmod(0o444)
        try:
            assert not probe.observe(request)["storage_writable"]
        finally:
            ledger.chmod(0o644)


@pytest.mark.parametrize("task", [*probe.COMMANDS, *probe.CUSTOM])
@pytest.mark.parametrize("fault", ["tasks.jsonl", "results.jsonl", "wrong_type", "logs"])
def test_scheduler_storage_required_even_with_writable_cache(storage, monkeypatch, task, fault):
    state, request = storage
    data = state / "scheduler/data"
    request.update(task_type=task)
    for name in ("tasks.jsonl", "results.jsonl"):
        (data / name).write_bytes(b"{}")
    result = {}
    probe.observe_release(request, result)
    assert result["storage_writable"]
    if fault == "wrong_type":
        (data / "results.jsonl").unlink()
        (data / "results.jsonl").mkdir()
    elif fault == "logs":
        target = state / "scheduler/logs"
        access = os.access
        monkeypatch.setattr(os, "access", lambda path, mode: path != target and access(path, mode))
    else:
        (data / fault).chmod(0o444)
    try:
        probe.observe_release(request, result)
        assert not result["storage_writable"]
        assert all(path.read_bytes() == b"{}" for path in data.iterdir() if path.is_file())
    finally:
        if fault.endswith(".jsonl"):
            (data / fault).chmod(0o644)
