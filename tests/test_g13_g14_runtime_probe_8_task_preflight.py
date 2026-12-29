"""The eight dispatch branches against the deployed status-only Results API. No live I/O."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from hashlib import sha256
import json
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
        metrics=["None"], native={}, requests=[], query=[], cache=tmp_path, loops=[{"ic": 0.0}],
        completed=("qe", "qe_Loop1"), qe_metrics={"Rank IC": 0.0}, unavailable=set(),
        nodes={n: dict(node_id=n, api_base_url="http://" + n, status="online", workspace_base="/data/qe",
                       capabilities=[*service._TASK_TYPE_COMMANDS, QE]) for n in (W, R)})
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    monkeypatch.setenv("AISTOCK_COMPUTE_NODE_ID", W)
    monkeypatch.setattr(service.DispatchService, "get_node", lambda self, node_id: state.nodes[node_id])
    monkeypatch.setattr(service.DispatchService, "_insert_task", lambda *a: pytest.fail("preflight inserted a task"))
    original = active_task_binding.freeze_active_dataset_task_binding

    def freeze(consumer_id, node_id):
        return original(consumer_id=consumer_id, node_id=node_id, resolver=lambda **scope: dict(
            **scope, schema_version="aistock_active_dataset_consumer_binding_v1", generation="g",
            candidate_root="/snapshot", release_id="release", cutoff="2026-11-30", resolved_once=True,
            legacy_fallback=False, profile_sha256="a" * 64, dataset_manifest_sha256="b" * 64))

    state.freeze = freeze
    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding", freeze)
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
        return httpx.Response(200, json=responses[path])

    client = httpx.AsyncClient

    def direct(**kw):
        assert kw["trust_env"] is False
        return client(transport=httpx.MockTransport(get), **kw)

    monkeypatch.setattr(httpx, "AsyncClient", direct)

    def native(n, req):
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
        return dict(result, **state.native)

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
        assert "wsl_runtime_required" in codes(both[R])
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
    (dict(kernel="other"), "worker_release_unverified"), (dict(python="3.12"), "worker_release_unverified"),
    (dict(memory_available_mb=None), "memory_available_mb_unverified"),
])
def test_node1_fails_closed(protocol, change, expected):
    protocol.native.update(change)
    report = run("fin_quant", node_id=R, compute_device="cpu")
    assert report["selected_node_id"] is None
    assert expected in codes(report["candidates"][0])


@pytest.mark.parametrize("path", ["/scheduler/tasks", "/system/metrics", "/_debug/paths"])
def test_health_alone_never_sufficient(protocol, path):
    protocol.unavailable.add(path)
    assert run(FULL, node_id=W)["selected_node_id"] is None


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
    protocol.native.update(memory_available_mb=42260)
    result = run(FULL, payload=payload)
    assert result["selected_node_id"] is None and "memory_insufficient" in codes(result["candidates"][0])
    protocol.native.update(memory_available_mb=60000, handler_available=False)
    assert run(FULL, payload=payload)["selected_node_id"] is None
    protocol.native.update(handler_available=True)
    conflict.return_value = {"status": "busy"}
    assert "legacy_retry_conflict" in codes(run(FULL, payload=payload)["candidates"][0])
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


def test_remote_uses_native_interpreter_without_legacy_import(monkeypatch):
    settings = SimpleNamespace(node1_python="/opt/python", node1_host="node1", node1_project_root="/legacy")
    monkeypatch.setattr(monthly_worker_nodes.MonthlyNodeRuntimeSettings, "from_env", lambda: settings)
    execute = Mock(return_value=SimpleNamespace(stdout=b'{"cpu_count":24}'))
    monkeypatch.setattr(monthly_subprocess, "run_headless", execute)
    request = dict(task_type="fin_factor_report", paths={"repo_root": "/releases/test"})
    assert admission.native_observation(R, request)["cpu_count"] == 24
    command, = execute.call_args.args
    assert command[0] == "ssh" and "/legacy" not in command[-1]
    parts = shlex.split(command[-1])
    assert parts[:5] == ["exec", "/opt/python", "-I", "-B", "-"] and json.loads(parts[5]) == request
    assert execute.call_args.kwargs["input"] == Path(probe.__file__).read_bytes()


def test_ssh_error_bounded_and_no_secret_echo(protocol, monkeypatch):
    monkeypatch.setattr(admission, "native_observation", Mock(side_effect=subprocess.CalledProcessError(
        255, ["ssh"], stderr=b"private diagnostic")))
    candidate, = run("fin_factor", node_id=R)["candidates"]
    assert not candidate["admitted"] and "ssh_transport_failed" in codes(candidate)
    assert "private diagnostic" not in str(candidate)


def test_native_cold_storage_is_real_and_read_only(tmp_path, monkeypatch):
    state = tmp_path / "state"
    for name in ("workspace", "log", "scheduler/data", "scheduler/logs"):
        (state / name).mkdir(parents=True)
    ledger = state / "scheduler/data/tasks.jsonl"
    ledger.write_bytes(b"{}")
    cli = tmp_path / "rdagent"
    cli.write_bytes(b"cli")
    cli.chmod(0o755)
    monkeypatch.setattr(sys, "executable", str(tmp_path / "python"))
    monkeypatch.setattr(probe, "release_digest", lambda repo, task: probe.code_digest(task))
    paths = dict(repo_root=str(tmp_path), workspace_root=str(state / "workspace"), log_root=str(state / "log"))
    result = {}
    probe.observe_release(dict(task_type="fin_model", paths=paths), result)
    assert result["handler_available"] and result["storage_writable"] and result["storage_readable"]
    assert not list((state / "log").iterdir()) and ledger.read_bytes() == b"{}"
    paths["log_root"] = str(tmp_path / "missing")
    probe.observe_release(dict(task_type="fin_model", paths=paths), result)
    assert not result["storage_writable"] and not result["storage_readable"]
