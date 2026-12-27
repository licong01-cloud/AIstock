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
    delta = dict(root=None, ready=["1"], definitions={"1": {"state": "enabled"}, "2": {"state": "enabled"}}, pending=["second"], unknown=[],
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
    monkeypatch.setattr(checks, "active_compute", lambda plan: {"status": "busy", "task_id": "running"})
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
    checks.publish_generation(plan, one, previous)
    with pytest.raises(ValueError, match="concurrent"):
        checks.publish_generation(plan, two, same)
    assert checks.published_root(plan) == one
    three, last = checks.stage_generation(plan)
    assert last == one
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
