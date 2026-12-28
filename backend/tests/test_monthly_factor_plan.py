import pytest

from backend.services.quantevolver.monthly_factor_plan import cache_delta, monthly_plan


@pytest.fixture
def snapshot():
    return dict(release_id="A", manifest_sha256="a"*64, pit_version="v1",
                universe_key="daily", rule_digest="b"*64, calendar_start="2020-01-02",
                start_date="2020-01-03", calendar_end="2020-02-28", backtest_end="2020-02-27")


def test_revision(snapshot):
    preview = monthly_plan(snapshot, {})
    assert preview["target_end"] == "2020-02-27"
    for change in (dict(release_id="B"), dict(pit_version="v2"), dict(rule_digest="c"*64)):
        revised = monthly_plan(snapshot | change, {})
        assert revised["binding_digest"] != preview["binding_digest"]
        with pytest.raises(ValueError):
            monthly_plan(snapshot | change, {"binding_digest": preview["binding_digest"]})


@pytest.mark.parametrize("params", [{"target_end": "2020-02-28"}, {"universe_key": "filtered_pool_old"}])
def test_conflicts(snapshot, params):
    with pytest.raises(ValueError):
        monthly_plan(snapshot, params)


def test_delta(snapshot):
    plan = monthly_plan(snapshot, {})
    definitions = {key: dict(state=key, digest="d") for key in ("disabled", "constant", "immature")}
    definitions.update({key: dict(state="enabled", digest="d") for key in ("x", "y", "z")})
    record = dict(binding_digest=plan["binding_digest"], moneyflow="m", definition_digest="d", status="SUCCESS")
    records = {"x": record, "y": record | dict(status="FAILED"), "z": record | dict(moneyflow="old")}
    assert cache_delta(plan, definitions, records, "m") == dict(
        disabled=["disabled"], constant=["constant"], immature=["immature"],
        ready=["x"], missing=["z"], failed=["y"])


def test_activation(monkeypatch, snapshot):
    from datetime import date
    from types import SimpleNamespace
    from backend.services.quantevolver import qe_active_dataset_profile as profiles
    from backend.services.quantevolver.monthly_factor_plan import resolve_monthly_plan

    def release(name, end):
        return SimpleNamespace(name=name, defaults=dict(train_start=snapshot["start_date"], backtest_end=end))

    active = release("A", snapshot["backtest_end"])
    monkeypatch.setattr(profiles, "load_active_qe_profile", lambda: active)
    monkeypatch.setattr(profiles, "_calendar_dates", lambda profile: [
        date.fromisoformat(snapshot[key]) for key in ("calendar_start", "backtest_end", "calendar_end")
    ])

    def resolve(profile, **scope):
        return dict(scope, schema_version="aistock_active_dataset_consumer_binding_v1",
                    generation=profile.name, release_id=profile.name, cutoff=profile.defaults["backtest_end"],
                    profile_sha256=profile.name.lower()*64, dataset_manifest_sha256=profile.name.lower()*64,
                    resolved_once=True, legacy_fallback=False)

    monkeypatch.setattr(profiles, "resolve_active_dataset_consumer_binding", resolve)

    def preview():
        return resolve_monthly_plan("node", {}, read_verified_pit=lambda binding: snapshot)

    original = preview()
    staged = release("B", snapshot["calendar_end"])
    assert preview() == original
    active = staged
    assert preview()["target_end"] == snapshot["calendar_end"]
    assert original["dataset_binding"]["release_id"] == "A"


def test_frozen_worker_roundtrip(monkeypatch):
    from types import SimpleNamespace
    from datetime import date
    from unittest.mock import MagicMock
    from backend.db import pg_pool
    from backend.services import canonical_equity_pit as authority
    from backend.services.quantevolver import monthly_factor_plan as monthly
    from backend.services.quantevolver import qe_active_dataset_profile as profiles

    cutoff = date(2024, 3, 29)
    profile = SimpleNamespace(
        release_id="sample-a", cutoff=cutoff, raw={"components": {"dataset_manifest_sha256": "a"*64}},
        defaults={"train_start": "2024-03-26", "backtest_end": "2024-03-28"})
    live = SimpleNamespace(
        rule_version=authority.CANONICAL_PIT_RULE_VERSION, authority_id=authority.CANONICAL_PIT_AUTHORITY_ID,
        universe_key=authority.CANONICAL_PIT_UNIVERSE_KEY, rule_parameters_digest=authority.canonical_rule_parameters_digest(),
        state_source_digest="e"*64, coverage_start=date(2024, 3, 26), coverage_end=cutoff)
    conn = MagicMock()
    conn.__enter__.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = [
        ("000001.SZ", date(2024, 3, 26), cutoff, None, None)]
    monkeypatch.setattr(pg_pool, "get_conn", lambda: conn)
    monkeypatch.setattr(authority.CanonicalPitAuthorityResolver, "resolve_live_binding", lambda self: live)
    monkeypatch.setattr(authority, "require_dataset_runtime_pit_policy", lambda *args: {"activation_generation": 1})
    monkeypatch.setattr(profiles, "load_active_qe_profile", lambda: profile)
    monkeypatch.setattr(profiles, "validate_controller_snapshot", lambda _: None)
    monkeypatch.setattr(profiles, "_calendar_dates", lambda _: [date(2024, 3, day) for day in range(26, 30)])
    monkeypatch.setattr(profiles, "resolve_active_dataset_consumer_binding", lambda profile, **scope: dict(
        scope, schema_version="aistock_active_dataset_consumer_binding_v1", generation="a",
        release_id=profile.release_id, cutoff=profile.cutoff.isoformat(), candidate_root="/datasets/a",
        profile_sha256="b"*64, dataset_manifest_sha256="a"*64, resolved_once=True, legacy_fallback=False))
    plan = monthly.current_plan({})
    payload = {**monthly.preview(plan), "monthly_binding": plan}
    profile.release_id = "sample-b"
    revised = monthly.current_plan({})
    assert revised["binding_digest"] != plan["binding_digest"]
    with pytest.raises(ValueError):
        monthly.current_plan({"binding_digest": plan["binding_digest"]})
    mask = monthly.verify_worker(payload)
    assert mask.is_formal_frozen
    eligible = mask.build_eligible_index(start_date=plan["start_date"], end_date=plan["backtest_end"],
                                         trading_dates=plan["calendar"])
    assert len(eligible) == 3
    assert payload["release_id"] == "sample-a"
    assert payload["as_of_date"] == "2024-03-28"
    with pytest.raises(ValueError):
        monthly.verify_worker({**payload, "end_date": "2024-03-29"})


def test_cache_publication_and_pit_only_rotation(monkeypatch, snapshot, tmp_path):
    import json
    from backend.services.quantevolver import factor_compute_preflight as checks

    monkeypatch.setattr(checks, "generation_root", lambda plan: tmp_path / plan["binding_digest"])
    a = monthly_plan(snapshot, {})
    b = monthly_plan(snapshot | {"pit_version": "v2"}, {})
    rows = [dict(id=index, factor_name=name, code_text_hash="d", is_available=name != "off")
            for index, name in enumerate(["x", "y", "off", "short", "flat"])]
    root, previous = checks.stage_generation(a)
    entries = {}
    for row in rows:
        name = row["factor_name"]
        (root / "single" / f"{name}.parquet").write_bytes(b"fixture")
        entries[name] = dict(binding_digest=a["binding_digest"], factor_id=str(row["id"]),
                             code_hash="d", window_train_start=a["start_date"],
                             window_backtest_end=a["backtest_end"], status="ok",
                             moneyflow_unit_contract_version=checks.MONEYFLOW_UNIT_CONTRACT_VERSION)
    entries["flat"]["classification"] = "constant"
    entries["short"]["classification"] = "immature"
    meta = root / "_meta.json"
    meta.write_text(json.dumps({"factors": entries}))
    assert checks.inspect_generation(a, rows=rows)["missing"] == ["0", "1", "3", "4"]
    import uuid
    from backend.services.quantevolver.qe_eval_v2_metric_engine import EVAL_WINDOWS
    batch_id = str(uuid.UUID(root.parent.name))
    enabled = [name for name in entries if name != "off"]
    for name in enabled:
        entries[name]["calc_batch_id"] = batch_id
    del entries["off"]
    checks.write_index(meta, {"factors": entries, "snapshot_status": "complete"})
    checks.stage_metrics(a, root, enabled, [dict(factor_name=name, eval_window=w)
                         for name in enabled for w in EVAL_WINDOWS], batch_id, "fixture")
    entries = json.loads(meta.read_text())["factors"]
    checks.publish_generation(a, root, previous)
    clean = checks.inspect_generation(a, rows=rows)
    assert clean["ready"] == ["0", "1"]
    assert clean["constant"] == ["4"] and clean["immature"] == ["3"]
    assert clean["disabled"] == ["2"]
    assert checks.inspect_generation(b, rows=rows)["ready"] == []
    stage, old = checks.stage_generation(a)
    entries["x"]["status"] = "failed"
    entries["y"]["code_hash"] = "other"
    (stage / "_meta.json").write_text(json.dumps({"factors": entries}))
    mixed = checks.inspect_generation(a, root=stage, rows=rows)
    assert mixed["missing"] == ["1"] and mixed["failed"] == ["0"]
    assert checks.published_root(a) == old == root
    assert checks.published_root(b) is None


def test_same_version_dispatch_and_correlation_guard(monkeypatch, snapshot):
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver.factor_metrics_scheduler import FactorMetricsScheduler

    plan = monthly_plan(snapshot, {}) | dict(factor_data_dir="/f", qlib_bin_path="/q", dataset_binding={})
    monkeypatch.setattr(checks, "current_plan", lambda options: plan)
    delta = dict(root=None, batches={"1": "x", "2": "y"}, ready=["1"], definitions={"1": {"state": "enabled"}, "2": {"state": "enabled"}}, pending=["second"], unknown=[],
                 names={"1": "first", "2": "second"})
    monkeypatch.setattr(checks, "inspect_generation", lambda *args: delta)
    with pytest.raises(ValueError, match="second"):
        checks.batch_inputs({}, correlation=True)
    payload = FactorMetricsScheduler()._build_official_full_compute_payload(
        factor_names=None, options={}, max_workers=1, timeout_per_factor=60)
    assert payload["monthly_binding"] == plan
    assert payload["factor_names"] == ["second"]
    assert payload["end_date"] == payload["data_date"] == plan["backtest_end"]
    delta.update(ready=["1", "2"], pending=[], root="/shared/run/factor_values")
    assert checks.batch_inputs({}, correlation=True)["factor_names"] == ["first", "second"]
    assert checks.batch_inputs({})["factor_names"] == []


@pytest.mark.parametrize("module", ["factor_correlation", "factor_metrics"])
def test_mcp_api_preview(monkeypatch, snapshot, module):
    from importlib import import_module

    mcp = import_module("backend.mcp.modules." + module)
    api = import_module("backend.routers." + module)
    plan = monthly_plan(snapshot, {})
    monkeypatch.setattr(api, "current_plan", lambda options: monthly_plan(snapshot, options))
    monkeypatch.setattr(api, "_rows", lambda *args: [])
    monkeypatch.setattr(api, "_one", lambda *args: {"total": 0})
    monkeypatch.setattr(api, "build_official_cache_preflight", lambda **args: {"ok": True})
    request = api.FactorMetricsPlanRequest if module == "factor_metrics" else api.FactorCorrelationPlanRequest
    route = api.plan_metrics if module == "factor_metrics" else api.plan_correlation
    assert route(request(**mcp._body({})))["binding_digest"] == plan["binding_digest"]
    with pytest.raises(api.HTTPException):
        route(request(**mcp._body({"universe_key": "filtered_pool_legacy"})))


def test_partial_matrix_never_published():
    from types import SimpleNamespace
    import numpy as np
    from backend.services.quantevolver.correlation_compute_service import require_complete_matrix

    names = ["x", "y", "z"]
    result = SimpleNamespace(matrix=np.eye(3), factor_names=names)
    validation = {"gate_status": "passed"}
    require_complete_matrix(result, names, [1, 2, 3], validation)
    with pytest.raises(ValueError):
        require_complete_matrix(result, names, [1, 2], validation)
    result.matrix[0, 1] = np.nan
    with pytest.raises(ValueError):
        require_complete_matrix(result, names, [1, 2, 3], validation)


def test_quota_refusal_has_delta_without_dispatch(monkeypatch, snapshot):
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver.factor_metrics_scheduler import FactorMetricsScheduler

    plan = monthly_plan(snapshot, {})
    monkeypatch.setattr(checks, "batch_inputs", lambda *args, **kw: {
        "factor_names": ["pending"], "monthly_binding": plan,
    })
    monkeypatch.setattr(checks, "active_compute", lambda plan, payload: {"status": "busy", "task_id": "running"})
    response = FactorMetricsScheduler().submit_job(None, "factor_metrics_compute", {})
    assert response["status"] == "busy" and response["task_id"] == "running"
    assert response["pending"] == ["pending"]
    assert response["ok"] is False


def test_workflow_locking(monkeypatch, snapshot, tmp_path):
    from backend.services.quantevolver import factor_compute_preflight as checks

    monkeypatch.setattr(checks, "generation_root", lambda plan: tmp_path)
    plan = monthly_plan(snapshot, {})
    one, previous = checks.stage_generation(plan)
    two, same = checks.stage_generation(plan)
    checks.write_index(one / "_meta.json", {"factors": {}, "snapshot_status": "complete", "metric_contract": 1, "frozen_identity": plan})
    checks.publish_generation(plan, one, previous)
    with pytest.raises(ValueError, match="concurrent"):
        checks.publish_generation(plan, two, same)
    assert checks.published_root(plan) == one
    three, last = checks.stage_generation(plan)
    assert last == one
    checks.write_index(three / "_meta.json", {"factors": {}, "snapshot_status": "complete", "metric_contract": 1, "frozen_identity": plan})
    checks.publish_generation(plan, three, last)
    assert checks.published_root(plan) == three
    assert one.is_dir()


def test_frozen_retry_after_another_activation(monkeypatch, snapshot):
    from backend.services.quantevolver import monthly_factor_plan as monthly
    from backend.services.quantevolver.official_factor_full_compute_dispatch_service import (
        OfficialFactorFullComputeDispatchService,
    )

    plan = monthly_plan(snapshot, {}) | {"dataset_binding": {"profile_sha256": "a" * 64}}
    persisted = {"monthly_binding": plan, "factor_names": ["x"], "definitions": {"42": {}}}
    monkeypatch.setattr(monthly, "verify_worker", lambda original: original is persisted)
    monkeypatch.setattr(monthly, "current_plan", lambda *args: pytest.fail("retry read active pointer"))

    class Capture:
        async def create_and_submit_task(self, data):
            assert data["dataset_binding"] == plan["dataset_binding"]
            assert data["payload"]["monthly_binding"] == plan
            return {"task_id": "retry", "status": "queued"}

    result = OfficialFactorFullComputeDispatchService(Capture()).submit(
        factor_names=["x"], factor_data_dir="/pinned", start_date=plan["start_date"],
        end_date=plan["backtest_end"], resumed_from_task_id="failed", resume_payload=persisted,
    )
    assert result["payload"]["release_id"] == "A"
    assert result["payload"]["end_date"] == plan["backtest_end"]


@pytest.mark.parametrize("job_id", ["J", None])
@pytest.mark.parametrize("fail_again", [False, True])
def test_batch_workspace_failed_subset_readback_and_publication(monkeypatch, tmp_path, snapshot, job_id, fail_again):
    import asyncio
    import json
    import uuid
    from unittest.mock import MagicMock

    import pandas as pd

    from backend.routers import quantevolver as route
    from backend.services import dispatch_service as dispatch
    from backend.services.quantevolver import monthly_factor_plan as monthly
    from backend.services.quantevolver import official_factor_full_compute_dispatch_service as full
    from backend.services.quantevolver import official_factor_batch_compute_service as batch
    from backend.services.quantevolver import factor_compute_preflight as checks
    from backend.services.quantevolver.qe_eval_v2_metric_engine import EVAL_WINDOWS

    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    plan = monthly_plan(snapshot, {})
    rotated = monthly_plan(snapshot | {"release_id": "B", "pit_version": "same-date-rotation"}, {})
    plan.update(dataset_binding={"binding_sha256": "a" * 64, "node_id": "fixture"},
                factor_data_dir="/f", qlib_bin_path="/q")
    records = {}
    requests = []
    svc = dispatch.DispatchService()
    node = {"node_id": "fixture", "api_base_url": "isolated"}

    def insert(data):
        dispatch_id = str(uuid.uuid4())
        records[dispatch_id] = dict(data, task_id=dispatch_id, status="pending",
                                    config=json.loads(json.dumps(data["config"])))
        return records[dispatch_id]

    class Client:
        def __init__(self, url):
            assert url == "isolated"

        async def get_scheduler_task(self, remote):
            return {"task": {"id": remote, "status": "fail", "payload": requests[-1]}}

        async def create_task(self, request):
            requests.append(request["payload"])
            raise RuntimeError("isolated submission boundary")

    async def submit(data):
        return await svc._create_custom_task(data, node)

    monkeypatch.setattr(svc, "_insert_task", insert)
    monkeypatch.setattr(svc, "_add_event", lambda *args: None)
    monkeypatch.setattr(svc, "_update_task_fields", lambda key, **kw: records[key].update(kw))
    monkeypatch.setattr(svc, "get_task", records.get)
    monkeypatch.setattr(svc, "create_and_submit_task", submit)
    monkeypatch.setattr(dispatch, "ComputeNodeClient", Client)
    monkeypatch.setattr(dispatch, "_freeze_dispatch_dataset_binding", lambda **kw: plan["dataset_binding"])
    monkeypatch.setattr(dispatch, "require_frozen_dataset_task_binding", lambda binding, **kw: binding)
    monkeypatch.setattr(dispatch, "frozen_dataset_environment", lambda binding: {
        "QE_QLIB_DATA_PATH": "/q", "RDAGENT_FACTOR_DATA_WSL": "/f"})
    monkeypatch.setattr(full, "DispatchService", lambda: svc)
    monkeypatch.setattr(monthly, "verify_worker", lambda payload: None)
    monkeypatch.setattr(route, "_active_cache_tasks", {})
    monkeypatch.setattr(route, "_invalidate_cache_meta", lambda: None)
    monkeypatch.setattr(route, "_load_factor_cache_dispatch_task_detail",
                        lambda key, **kw: route._dispatch_factor_cache_task(records[key]))
    monkeypatch.setattr(route, "_load_official_factor_checkpoint", lambda task: {"retry_factor_names": ["y"]})
    connection = MagicMock()
    connection.__enter__.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = [("y",)]
    monkeypatch.setattr(route, "get_conn", lambda: connection)
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda *args: None)
    monkeypatch.setenv("AISTOCK_DATASET_BINDING_SHA256", plan["dataset_binding"]["binding_sha256"])
    rows = [dict(id=i, factor_name=name, code_text=name, code_text_hash=batch._code_hash(name),
                 is_available=True) for i, name in enumerate(("x", "y"), 1)]
    calls = []

    def run(frozen, subset, task, failed=None, staged=None):
        service = staged or batch.OfficialFactorBatchComputeService()
        previous = checks.published_root(frozen)
        if staged is None:
            service._monthly = frozen
            service._generation_dir, previous = checks.stage_generation(frozen)
        service._factor_keys = {row["factor_name"]: str(row["id"]) for row in rows}
        root = service._cache_root
        identity = str(uuid.UUID(root.parent.name))
        pending = []
        for name in subset:
            calls.append((task, name))
            if failed == name:
                service._record_error_meta(name, name, "fixture")
                continue
            service._write_single_atomic(name, pd.DataFrame({"value": [1., 2.]}))
            service._update_meta_atomic({name: dict(
                status="ok", factor_id=service._factor_keys[name], code_hash=batch._code_hash(name),
                window_train_start=frozen["start_date"], window_backtest_end=frozen["backtest_end"],
                moneyflow_unit_contract_version=checks.MONEYFLOW_UNIT_CONTRACT_VERSION,
                binding_digest=frozen["binding_digest"], calc_batch_id=identity)},
                data_start=frozen["start_date"], data_end=frozen["backtest_end"],
                factor_data_dir="/f", qlib_bin_path=None, universe_meta={}, base_cache_manifest={})
            pending.extend(dict(factor_name=name, eval_window=window, rank_ic_mean=0.1)
                           for window in EVAL_WINDOWS)
        count, failures = checks.stage_metrics(frozen, root, subset, pending, identity, task)
        assert count == len(EVAL_WINDOWS) * (len(subset) - bool(failed))
        assert failures == ([failed] if failed else [])
        service._eligibility_service.list_eligible_factors = lambda **kw: rows
        promotion = service._promote_snapshot_if_ready(
            overall_success=not failed, cfg=batch.BatchComputeConfig(subset, "/f", frozen["start_date"],
                                                                     frozen["backtest_end"], task_id=task),
            eligible_names=subset, start_date=frozen["start_date"], end_date=frozen["backtest_end"],
            universe_meta={}, base_cache_manifest={}, qlib_bin_path=None)
        return root, previous, promotion["status"]

    def worker(dispatch_id, failed_name=None):
        payload = requests[-1]
        service = batch.OfficialFactorBatchComputeService()
        cfg = service._coerce_config(payload)
        stored = records[dispatch_id]["config"]["payload"]
        assert cfg.task_id and cfg.task_id != dispatch_id
        assert checks.attempt_path(plan, stored["task_id"]) == checks.attempt_path(plan, cfg.task_id)
        assert payload["monthly_binding"] == plan

        # Stop after real worker staging, before any compute. Feed synthetic outputs below.
        class Staged(Exception):
            pass

        def stop_before_compute():
            raise Staged

        service._assert_official_cache_root = stop_before_compute
        with pytest.raises(Staged):
            service.compute(payload)
        return run(plan, cfg.factor_names, cfg.task_id, failed_name, staged=service)

    initial = asyncio.run(submit(dict(
        task_type="official_factor_full_compute", task_name="A", dataset_binding=plan["dataset_binding"],
        payload=dict(task_id=job_id, monthly_binding=plan, definitions={"1": {}, "2": {}},
                     factor_names=["x", "y"], start_date=plan["start_date"], end_date=plan["backtest_end"],
                     factor_data_dir="/f", qlib_bin_path="/q"))))
    dispatch_id = initial["task_id"]
    assert dispatch_id != job_id
    if job_id:
        assert requests[-1]["task_id"] == job_id
    failed, _, status = worker(dispatch_id, "y")
    assert status == "not_promoted" and not checks.published_root(plan)
    delta = checks.inspect_generation(plan, rows=rows)
    assert delta["failed"] == ["2"] and delta["missing"] == ["1"]
    first_bytes = (failed / "single/x.parquet").read_bytes()
    sibling = checks.metric_path(failed, "x").read_bytes()
    active, old, status = run(rotated, ["x", "y"], "B")
    assert status == "promoted"
    checks.publish_generation(rotated, active, old)
    saved = list(checks.metric_rows(active))
    pointer = checks.generation_root(rotated) / "current.json"
    before = pointer.read_bytes()
    for again in ([True, False] if fail_again else [False]):
        records[dispatch_id]["remote_task_id"] = str(len(requests))
        retry = route.factor_cache_retry_failed(dispatch_id, route.FactorCacheRetryFailedRequest(workers=1))
        assert retry["resumed_from_task_id"] == dispatch_id
        assert requests[-1]["resume_attempt_id"] == records[dispatch_id]["config"]["payload"]["task_id"]
        assert retry["task_id"] != dispatch_id
        dispatch_id = retry["task_id"]
        recovery, previous, status = worker(dispatch_id, "y" if again else None)
        assert status == ("not_promoted" if again else "promoted")
        assert [name for task, name in calls if task == requests[-1]["task_id"]] == ["y"]
    assert (recovery / "single/x.parquet").read_bytes() == first_bytes
    assert checks.metric_path(recovery, "x").read_bytes() == sibling
    checks.publish_generation(plan, recovery, previous)
    assert {row["factor_name"] for row in checks.metric_rows(checks.published_root(plan))} == {"x", "y"}
    assert pointer.read_bytes() == before
    assert {(row["factor_name"], row["eval_window"]) for row in checks.metric_rows(recovery)} == {
        (name, window) for name in ("x", "y") for window in EVAL_WINDOWS}
    assert checks.published_root(rotated) == active
    assert list(checks.metric_rows(active)) == saved
    pinned, receipt = checks.resolve_published_version(plan["binding_digest"], recovery.parent.name)
    assert pinned == recovery and receipt["release_id"] == "A"
    first, prior, _ = run(plan, ["x"], "first")
    loser, same, _ = run(plan, ["x"], "second")
    with monkeypatch.context() as ctx:
        real_replace = checks.os.replace
        def interrupt(source, dest):
            if dest.name == "current.json" and dest.parent == checks.generation_root(plan):
                raise OSError("post-write failure")
            real_replace(source, dest)
        ctx.setattr(checks.os, "replace", interrupt)
        with pytest.raises(OSError, match="post-write"):
            checks.publish_generation(plan, first, prior)
    assert checks.published_root(plan) == recovery
    attempt = checks.attempt_path(plan, "first")
    checks.write_index(attempt, dict(json.loads(attempt.read_text()), publish_only=["x"]))
    service = batch.OfficialFactorBatchComputeService()
    service._monthly = plan
    request = dict(task_id="recover", factor_names=["x"], definitions={"1": checks.inspect_generation(
        plan, root=first, rows=rows)["definitions"]["1"]})
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **kw: rows)
    result = service._recover_metric_publication(request, "first")
    assert result["total_metrics_inserted"] == 0 and checks.published_root(plan) == first
    assert service._recover_metric_publication(request, "first")["published_generation"] == first.parent.name
    with pytest.raises(ValueError, match="concurrent"):
        checks.publish_generation(plan, loser, same)
    assert checks.metric_path(recovery, "x").read_bytes() == sibling
    assert (recovery / "single/x.parquet").read_bytes() == first_bytes
    assert list(checks.metric_rows(active)) == saved
    broken = checks.metric_path(loser, "x")
    payload = json.loads(broken.read_text())
    payload["rows"].pop()
    checks.write_index(broken, payload)
    assert checks.inspect_generation(plan, root=loser, rows=rows)["pending"] == ["x"]
    damaged, base, _ = run(plan, ["y"], "damaged")
    (damaged / "single/y.parquet").write_bytes(b"truncated")
    with pytest.raises(ValueError, match="readback"):
        checks.publish_generation(plan, damaged, base)
    assert checks.published_root(plan) == first


@pytest.mark.parametrize("domain", ["factor_metrics", "factor_correlation"])
def test_submit_requires_frozen_identity(monkeypatch, snapshot, domain):
    from importlib import import_module

    api = import_module("backend.routers." + domain)
    mcp = import_module("backend.mcp.modules." + domain)
    plan = monthly_plan(snapshot, {})
    active = dict(snapshot)
    monkeypatch.setattr(api, "current_plan", lambda options: monthly_plan(active, options))
    model = api.FactorMetricsSubmitRequest if domain == "factor_metrics" else api.FactorCorrelationSubmitRequest
    scheduler = api.factor_metrics_scheduler if domain == "factor_metrics" else api.correlation_scheduler
    submitted = []
    def submit(*args, **kwargs):
        submitted.append(args[2])
        return dict(ok=True, job_id="frozen", **plan)
    monkeypatch.setattr(scheduler, "submit_job", submit)
    confirm = api.SUBMIT_FACTOR_METRICS_CONFIRM if domain == "factor_metrics" else api.SUBMIT_FACTOR_CORRELATION_CONFIRM
    body = dict(release_id=plan["release_id"], binding_digest=plan["binding_digest"])
    for invalid in ({}, body | {"stock_pool": "old"}, body | {"filtered_pool_key": "old"},
                    body | {"data_date": "2020-02-26"}):
        with pytest.raises((api.HTTPException, ValueError)):
            api.submit_confirmed(model(**mcp._body(invalid), confirm=confirm))
    response = api.submit_confirmed(model(**mcp._body(body), confirm=confirm))
    active["release_id"] = "B"
    with pytest.raises(api.HTTPException):
        api.submit_confirmed(model(**mcp._body(body), confirm=confirm))
    assert len(submitted) == 1 and response["release_id"] == "A"


def test_page_preview_request_contract(monkeypatch, snapshot):
    from pathlib import Path
    from backend.routers import quantevolver_evolution as ui
    from backend.services.quantevolver import monthly_factor_plan as monthly
    from backend.services.quantevolver.correlation_scheduler import correlation_scheduler
    from pydantic import ValidationError

    app = Path(__file__).resolve().parents[2] / "frontend/src/app/quantevolver/factor-correlation"
    assert "onCompute(binding)" in (app / "components/ComputePanel.tsx").read_text(encoding="utf-8")
    assert "...binding, force_recompute: true" in (app / "page.tsx").read_text(encoding="utf-8")
    active = dict(snapshot)
    monkeypatch.setattr(monthly, "current_plan", lambda options: monthly_plan(active, options))
    monkeypatch.setattr(correlation_scheduler, "submit_job", lambda *args: dict(ok=True, **monthly_plan(active, args[2])))
    frozen = monthly_plan(snapshot, {})
    payload = dict(binding_digest=frozen["binding_digest"], release_id="A", force_recompute=True, include_disabled=False)
    with pytest.raises(ValidationError):
        ui.CorrelationComputeRequest(**payload, stock_pool="legacy")
    with pytest.raises(ui.HTTPException):
        ui.compute_correlations(ui.CorrelationComputeRequest())
    assert ui.compute_correlations(ui.CorrelationComputeRequest(**payload))["release_id"] == "A"
    active["release_id"] = "B"
    with pytest.raises(ui.HTTPException):
        ui.compute_correlations(ui.CorrelationComputeRequest(**payload))

@pytest.mark.parametrize("domain", ["factor_metrics", "factor_correlation"])
def test_job_lookup_uses_stored_preview_after_rotation(monkeypatch, snapshot, domain):
    import json
    from importlib import import_module

    api = import_module("backend.routers." + domain)
    frozen = monthly_plan(snapshot, {})
    summary = dict(frozen, job_id="old")
    monkeypatch.setattr(api, "current_plan", lambda options: pytest.fail("job must not consult active release"))
    if domain == "factor_metrics":
        monkeypatch.setattr(api, "_job", lambda *args: dict(job_id="old", summary=json.dumps(summary)))
    else:
        monkeypatch.setattr(api, "_one", lambda *args: dict(job_id="old", summary=summary))
    result = api.get_job("old")
    for key in ("release_id", "manifest_sha256", "binding_digest", "target_end", "end_date", "as_of_date",
                "data_date", "universe_key", "pit_version"):
        assert result[key] == result["job"]["summary"][key] == frozen[key]
