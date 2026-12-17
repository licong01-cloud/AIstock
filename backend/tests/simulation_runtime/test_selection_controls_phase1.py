from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.routers import advisory, simulation_runtime
from backend.services.advisory_program import (
    AdvisoryProgramService, InMemoryAdvisoryProgramRepository, binding_to_dict,
)
from backend.services.selection_center.industry_tree import SelectionIndustryTreeService
from backend.services.selection_center.risk_policy import StPitRiskDecisionProvider, StockRiskPolicyService
from backend.services.selection_center.runtime_profile import (
    SelectionControlsInput, parse_selection_runtime_profile,
)
from backend.services.simulation_runtime.localsim_native_context import selection_config_from_localsim_profile
from backend.services.simulation_runtime.localsim_product_authority import LocalSimProductAuthority
from backend.services.simulation_runtime.localsim_runtime_profile import LocalSimRuntimeProfileConfigRequestV1
from backend.services.strategy_package.models import PackageStatus
from backend.services.strategy_package.r2719_policy import R2719_COMBINATION
from backend.services.trading_core.errors import RuntimeConfigInvalidError

DAY = date(2025, 12, 1)
MANIFEST = "a" * 64
ORDINARY = "pkg_ordinary"
ROLE = "pkg_role"


class MarketCalendar:
    def next_trading_day(self, day, *, inclusive):
        return day if inclusive else day + timedelta(days=1)


class PackageReader:
    def get(self, package_id):
        method = R2719_COMBINATION if package_id == ROLE else "weighted"
        return SimpleNamespace(
            package_id=package_id, manifest_sha256=MANIFEST, package_status=PackageStatus.PAPER_ENABLED,
            current_manifest=lambda: SimpleNamespace(
                alpha_combination_policy=SimpleNamespace(method=method),
            ),
        )


class PackageService:
    def paper_simulation_admission(self, package_id, *, governance_limit, consumer):
        return {"manifest_sha256": MANIFEST, "paper_simulation_allowed": True}


@pytest.fixture
def advisory_app(monkeypatch):
    monkeypatch.setattr(SelectionIndustryTreeService, "sw2_tree", lambda self: [
        {"children": [{"l2_code": "801125.SI"}, {"l2_code": "801181.SI"}, {"l2_code": "801183.SI"}]}
    ])
    repository = InMemoryAdvisoryProgramRepository()
    service = AdvisoryProgramService(
        repository=repository, selection_service=SimpleNamespace(package_repository=PackageReader()),
        calendar_provider=MarketCalendar(), now_provider=lambda: datetime(2025, 12, 1, tzinfo=UTC),
    )
    api = FastAPI()
    api.include_router(advisory.router)
    api.dependency_overrides[advisory.get_advisory_program_service] = lambda: service
    return TestClient(api), service, repository


def _create(client, *, package=ORDINARY, controls=None):
    return client.post("/advisory/programs", json={
        "program_name": "Phase 1", "package_mode": "single_package", "package_ids": [package],
        "selection_controls": controls,
    })


def _apply(client, program_id, binding):
    base = f"/advisory/programs/{program_id}/bindings"
    defaults = client.get(f"{base}/defaults").json()
    return client.post(f"{base}/apply", json={
        "binding": {"package_mode": "single_package", "package_ids": [ORDINARY], **binding},
        "activation_reason": "Phase 1",
        **{key: defaults[key] for key in (
            "expected_program_version", "expected_binding_version_id", "effective_from_trade_date",
        )},
    })


def test_advisory_create_apply_and_stale_review_override(advisory_app):
    client, service, repository = advisory_app
    response = _create(client, controls={
        "industry_blacklist": ["801181.SI", "801125.si", "801183.SI", "801125.SI"],
        "st_block_buy": True,
    })
    assert response.status_code == 200, response.text
    record = response.json()
    program_id = record["program"]["program_id"]
    binding = repository.get_active_binding_version(program_id)
    old_config = binding.runtime_config_json
    actual = service._runtime_config_for_binding(binding, {
        "runtime_profile": {"industry_blacklist": [], "risk_policy": {"enabled": False}, "hmm": {"enabled": True}},
        ORDINARY: {"runtime_profile": {"industry_blacklist": [], "selection": {"top_k": 2}}},
    }, manual_review=True)
    profile = parse_selection_runtime_profile(actual)
    assert profile.industry_blacklist == ["801125.SI", "801181.SI", "801183.SI"]
    assert profile.risk_policy.enabled and profile.risk_policy.hard_actions == ["block_buy"]
    assert actual[ORDINARY]["runtime_profile"]["industry_blacklist"] == profile.industry_blacklist
    assert profile.hmm.enabled is False

    captured_defaults = client.get(f"/advisory/programs/{program_id}/bindings/defaults").json()
    result = _apply(client, program_id, {
        "selection_controls": {"industry_blacklist": [], "st_block_buy": False},
    })
    assert result.status_code == 200, result.text
    successor = result.json()["binding"]
    assert successor["effective_from_trade_date"] > record["binding"]["effective_from_trade_date"]
    assert successor["runtime_config_json"]["runtime_profile"]["industry_blacklist"] == []
    archived = next(row for row in repository.list_binding_versions(program_id)
                    if row.binding_version_id == binding.binding_version_id)
    assert archived.runtime_config_json == old_config
    assert binding_to_dict(binding)["binding_payload_hash"] == record["binding"]["binding_payload_hash"]

    stale = client.post(f"/advisory/programs/{program_id}/bindings/apply", json={
        "binding": {"package_mode": "single_package", "package_ids": [ORDINARY]},
        "activation_reason": "stale request",
        **{key: captured_defaults[key] for key in ("expected_program_version", "expected_binding_version_id")},
    })
    assert stale.status_code == 400, stale.text
    assert "ADVISORY_BINDING_EXPECTED_VERSION_CONFLICT" in stale.text


def test_advisory_alias_precedence_and_hmm_configured_state(advisory_app):
    client, service, repository = advisory_app
    program = _create(client).json()["program"]
    pid = program["program_id"]
    original = repository.get_active_binding_version(pid)
    legacy = replace(original, runtime_config_json={
        "sector_blacklist": ["801125.SI"], "enable_sector_hmm": True,
        "hmm_model_snapshot_id": "snapshot", "hmm_signal_preset": "preset_A",
    })
    original_hash = binding_to_dict(legacy)["binding_payload_hash"]
    raw = service._runtime_config_for_binding(legacy, {"runtime_profile": {"industry_blacklist": [], "hmm": {"enabled": False}}},
                                              manual_review=True)
    assert raw["enable_sector_hmm"] and raw.get("runtime_profile", {}) == {}
    assert binding_to_dict(legacy)["binding_payload_hash"] == original_hash
    result = _apply(client, pid, {"runtime_config_json": {
        "industry_blacklist": ["801125.SI"], "sector_blacklist": ["801181.SI"],
    }})
    assert result.status_code == 200, result.text
    view = client.get("/advisory/selection-controls", params={"package_id": ORDINARY, "program_id": pid}).json()
    assert view["industry_blacklist"] == ["801125.SI"]
    assert view["hmm"]["admission"]["DB_HISTORICAL"]["status"] == "BLOCKED"
    blocked = _apply(client, pid, {"runtime_config_json": {
        "enable_sector_hmm": True, "hmm_model_snapshot_id": "snapshot", "hmm_signal_preset": "preset_A",
    }})
    assert blocked.status_code >= 400
    nested = _apply(client, pid, {"runtime_config_json": {
        ORDINARY: {"runtime_profile": {"hmm": {
            "enabled": True, "model_snapshot_id": "snapshot", "signal_preset": "preset_A",
        }}},
    }})
    assert nested.status_code >= 400
    assert "HMM_DAILY_ADMISSION_NOT_AVAILABLE" in nested.text


def test_advisory_legacy_runtime_replacement_preserves_universe_and_disabled_hmm(advisory_app):
    client, service, repository = advisory_app
    universe = {"mode": "single_index", "pool_ids": ["csi300"]}
    response = client.post("/advisory/programs", json={
        "program_name": "Legacy binding",
        "package_mode": "single_package",
        "package_ids": [ORDINARY],
        "universe_selection": universe,
    })
    assert response.status_code == 200, response.text
    pid = response.json()["program"]["program_id"]
    replacement = {"hmm": {"enabled": True}}
    result = _apply(client, pid, {"runtime_config_json": replacement})
    assert result.status_code == 200, result.text
    assert result.json()["binding"]["runtime_config_json"] == {**replacement, "universe_selection": universe}
    view = client.get("/advisory/selection-controls", params={"package_id": ORDINARY, "program_id": pid})
    assert view.status_code == 200, view.text
    assert view.json()["hmm"]["enabled"] is False

    extended = {"runtime_profile": {
        "hmm": {"enabled": False, "signal_preset": "binding"},
        "tradability": {"exclude_suspended": True, "limit_policy": "binding"},
    }}
    result = _apply(client, pid, {"runtime_config_json": extended})
    assert result.status_code == 200, result.text
    binding = repository.get_active_binding_version(pid)
    review = service._runtime_config_for_binding(
        binding, {"runtime_profile": {"hmm": {"signal_preset": "review"}}}, manual_review=True,
    )
    assert review["runtime_profile"]["hmm"] == {"enabled": False, "signal_preset": "review"}
    assert review["runtime_profile"]["tradability"] == extended["runtime_profile"]["tradability"]
    assert binding.runtime_config_json == {**extended, "universe_selection": universe}


def test_advisory_rejects_unknown_industry_and_role_override(advisory_app):
    client, _, _ = advisory_app
    payload = {"industry_blacklist": ["899999.SI"], "st_block_buy": False}
    response = _create(client, controls=payload)
    assert response.status_code >= 400
    assert "SELECTION_SW2_CODE_UNKNOWN" in response.text
    response = _create(client, package=ROLE, controls={"industry_blacklist": [], "st_block_buy": False})
    assert response.status_code >= 400
    assert "SELECTION_ACCOUNT_ROLE_CONTRACT" in response.text
    role = client.get("/advisory/selection-controls", params={"package_id": ROLE}).json()
    assert role["status"] == "ROLE_LOCKED"
    assert role["hmm"]["admission"]["DATASET_FILES"]["status"] == "ROLE_LOCKED"


def _request(*, controls=None, hmm=None):
    return LocalSimRuntimeProfileConfigRequestV1.model_validate({
        "daily_strategy": {"strategy_id": "daily_selection_v1", "strategy_version": "v1", "top_k": 20,
                           "industry_filters": ["801125.SI"], "sector_filters": ["801181.SI"]},
        "hmm": hmm or {"enabled": False},
        "risk_policy": {"max_position_weight": 0.17},
        "fee_policy": {"open_cost": 0.000095, "close_cost": 0.000595, "min_cost": 5},
        "selection_controls": controls,
    })


@pytest.mark.parametrize("enabled", [True, False])
def test_localsim_clears_both_lists_and_splits_st_policy(enabled):
    authority = LocalSimProductAuthority(
        profile_repository=SimpleNamespace(), package_repository=PackageReader(), package_service=PackageService(),
    )
    legacy = _request().materialize(runtime_variant_materialized_config=None)
    old_bytes = legacy.model_dump_json()
    request = _request(controls={"industry_blacklist": [], "st_block_buy": enabled})
    version, receipt = authority.validate_and_materialize_config(
        package_id=ORDINARY, manifest_sha256=MANIFEST, config=request,
    )
    assert legacy.model_dump_json() == old_bytes
    assert "selection_controls_version" not in legacy.model_dump(mode="json")
    assert version.daily_strategy.industry_filters == version.daily_strategy.sector_filters == ()
    assert version.risk_policy["max_position_weight"] == 0.17
    assert version.fee_policy == legacy.fee_policy
    assert receipt["materialized_config_sha256"]
    runtime = selection_config_from_localsim_profile(version)
    assert runtime["canonical_pit_authority_profile"] == version.canonical_pit_authority_profile
    profile = parse_selection_runtime_profile(runtime)
    assert profile.industry_blacklist == []
    assert profile.risk_policy.enabled is enabled
    assert profile.risk_policy.hard_actions == ["block_buy"]
    assert "max_position_weight" not in runtime["runtime_profile"]["risk_policy"]
    provider = StPitRiskDecisionProvider(span_loader=lambda *args, **kwargs: [])
    risk = StockRiskPolicyService(providers={"st_pit": provider})
    decisions = risk.evaluate(symbols=["000001.SZ"], trade_date=DAY, profile=profile.risk_policy)
    if enabled:
        assert decisions["000001.SZ"].can_buy is False and decisions["000001.SZ"].force_exit is False
    else:
        assert decisions["000001.SZ"].can_buy and not decisions["000001.SZ"].source_events


def test_localsim_hmm_readback_and_historical_release_gate():
    hmm = {"enabled": True, "snapshot_id": "snap", "model_version": "snap", "preset": "preset_A"}
    legacy = _request(hmm=hmm).materialize(runtime_variant_materialized_config=None)
    version = SimpleNamespace(package_id=ORDINARY, manifest_sha256=MANIFEST, config_sha256="b" * 64,
                              config_json=legacy.model_dump(mode="json"))
    authority = LocalSimProductAuthority(
        profile_repository=SimpleNamespace(get_version=lambda _: version), package_repository=PackageReader(),
        package_service=PackageService(),
    )
    api = FastAPI()
    api.include_router(simulation_runtime.router)
    delegate = SimpleNamespace(authority=authority)
    api.dependency_overrides[simulation_runtime.get_localsim_product_service] = lambda: delegate
    client = TestClient(api)
    view = client.get("/simulation-runtime/localsim/selection-controls", params={
        "package_id": ORDINARY, "profile_version_id": "legacy",
    })
    assert view.status_code == 200, view.text
    data = view.json()
    assert data["industry_blacklist"] == ["801125.SI", "801181.SI"]
    assert data["hmm"]["enabled"] and data["hmm"]["snapshot_id"] == "snap"
    assert data["hmm"]["admission"]["DATASET_FILES"]["reason_code"] == "FROZEN_DATASET_HMM_INPUT_UNCOVERED"
    with pytest.raises(RuntimeConfigInvalidError) as caught:
        authority.require_new_release_hmm_admission("legacy", historical=True)
    assert caught.value.context["reason_code"] == "FROZEN_DATASET_HMM_INPUT_UNCOVERED"

    controls = SelectionControlsInput(industry_blacklist=[], st_block_buy=False)
    with pytest.raises(RuntimeConfigInvalidError) as caught:
        authority.validate_and_materialize_config(package_id=ORDINARY, manifest_sha256=MANIFEST,
            config=_request(controls=controls.model_dump(), hmm=hmm))
    assert caught.value.context["reason_code"] == "HMM_DAILY_ADMISSION_NOT_AVAILABLE"
    off, _ = authority.validate_and_materialize_config(package_id=ORDINARY, manifest_sha256=MANIFEST,
        config=_request(controls={**controls.model_dump(), "disable_hmm": True}, hmm=hmm))
    assert off.hmm.enabled is False
    assert legacy.hmm.enabled is True

    role = client.get("/simulation-runtime/localsim/selection-controls", params={"package_id": ROLE})
    assert role.status_code == 200, role.text
    assert role.json()["hmm"]["admission"]["DATASET_FILES"]["status"] == "ROLE_LOCKED"
    with pytest.raises(RuntimeConfigInvalidError) as caught:
        authority.validate_and_materialize_config(
            package_id=ROLE, manifest_sha256=MANIFEST, config=_request(controls=controls.model_dump()),
        )
    assert caught.value.context["reason_code"] == "SELECTION_ACCOUNT_ROLE_CONTRACT"

    invalid_fee = _request(controls=controls.model_dump()).model_copy(update={"fee_policy": {"commission_bps": 3}})
    with pytest.raises(RuntimeConfigInvalidError) as caught:
        authority.validate_and_materialize_config(package_id=ORDINARY, manifest_sha256=MANIFEST, config=invalid_fee)
    assert caught.value.context["reason_code"] == "LOCALSIM_FEE_POLICY_INVALID"


def test_advisory_package_hmm_requires_explicit_disable_and_preserves_legacy_fields(advisory_app):
    client, _, repository = advisory_app
    program = _create(client).json()["program"]
    pid = program["program_id"]
    active = repository.get_active_binding_version(pid)
    legacy = replace(active, runtime_config_json={
        "runtime_profile": {"tradability": {"limit_policy": "legacy_global"}},
        ORDINARY: {
            "runtime_profile": {
                "industry_blacklist": ["801181.SI"],
                "tradability": {"limit_policy": "legacy_package"},
                "risk_policy": {"enabled": True, "hard_actions": ["block_buy"], "strict_data_ready": False},
                "hmm": {"enabled": True, "model_snapshot_id": "snap_1", "signal_preset": "preset_A"},
            },
            "selection_artifact_config": {"inference_backend": "local"},
        },
    })
    repository.binding_versions[repository.binding_versions.index(active)] = legacy
    before = binding_to_dict(legacy)

    response = client.get("/advisory/selection-controls", params={"package_id": ORDINARY, "program_id": pid})
    assert response.status_code == 200, response.text
    view = response.json()
    assert view["industry_blacklist"] == ["801181.SI"]
    assert view["successor_industry_blacklist"] == view["industry_blacklist"]
    assert view["st_enabled"] and view["st_actions"] == ["block_buy"]
    assert view["hmm"]["enabled"] and view["hmm"]["successor_enabled"]
    assert view["hmm"]["snapshot_id"] == "snap_1"
    assert view["hmm"]["preset"] == "preset_A"

    controls = {"industry_blacklist": [], "st_block_buy": True, "disable_hmm": False}
    rejected = _apply(client, pid, {"selection_controls": controls})
    assert rejected.status_code == 400, rejected.text
    assert "HMM_DAILY_ADMISSION_NOT_AVAILABLE" in rejected.text
    assert binding_to_dict(repository.get_active_binding_version(pid)) == before

    controls["disable_hmm"] = True
    applied = _apply(client, pid, {"selection_controls": controls})
    assert applied.status_code == 200, applied.text
    successor = applied.json()["binding"]["runtime_config_json"]
    assert successor["runtime_profile"]["tradability"] == {"limit_policy": "legacy_global"}
    package_config = successor[ORDINARY]
    assert package_config["runtime_profile"]["tradability"] == {"limit_policy": "legacy_package"}
    assert package_config["selection_artifact_config"] == {"inference_backend": "local"}
    assert package_config["runtime_profile"]["industry_blacklist"] == []
    assert package_config["runtime_profile"]["hmm"] == {"enabled": False}
    assert package_config["runtime_profile"]["risk_policy"]["strict_data_ready"] is False
    archived = next(row for row in repository.list_binding_versions(pid)
                    if row.binding_version_id == legacy.binding_version_id)
    assert archived.runtime_config_json == legacy.runtime_config_json
    assert archived.effective_to_trade_date.isoformat() == applied.json()["binding"]["effective_from_trade_date"]
    before_retirement = replace(
        archived, activation_status=legacy.activation_status, effective_to_trade_date=legacy.effective_to_trade_date,
    )
    assert binding_to_dict(before_retirement)["binding_payload_hash"] == before["binding_payload_hash"]


def test_advisory_legacy_review_keeps_controls_when_override_adds_package_profile(advisory_app):
    client, service, repository = advisory_app
    program = _create(client).json()["program"]
    active = repository.get_active_binding_version(program["program_id"])
    legacy = replace(active, runtime_config_json={"runtime_profile": {
        "industry_blacklist": ["801125.SI"],
        "hmm": {"enabled": True, "model_snapshot_id": "snap_1", "signal_preset": "preset_A"},
    }})
    config = service._runtime_config_for_binding(legacy, {
        ORDINARY: {"runtime_profile": {
            "industry_blacklist": [],
            "hmm": {"enabled": False},
            "selection": {"top_k": 2},
        }},
    }, manual_review=True)
    profile = config[ORDINARY]["runtime_profile"]
    assert profile["industry_blacklist"] == ["801125.SI"]
    assert profile["hmm"] == legacy.runtime_config_json["runtime_profile"]["hmm"]
    assert profile["selection"] == {"top_k": 2}
